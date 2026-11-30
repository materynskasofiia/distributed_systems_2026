"""Iteration 3, quorum append: without a majority of nodes the master is read-only."""
from __future__ import annotations

import httpx
import pytest

from replicated_log.core.health import HeartbeatPolicy
from replicated_log.core.master import MasterNode, NoQuorumError
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.apps import create_master_app
from tests.harness.mocked_transport import MockedTransport
from tests.helpers import eventually, texts

FAST = RetryPolicy(attempt_timeout=0.3, max_attempt_timeout=0.6, initial_delay=0.1, max_delay=0.4)
HEARTBEAT = HeartbeatPolicy(interval=0.1, timeout=0.1, unhealthy_after=3)


def mode(master: MasterNode) -> str:
    return master.health()["mode"]


async def test_quorum_is_a_majority_of_all_nodes():
    for secondaries, quorum in ((1, 2), (2, 2), (3, 3), (4, 3)):
        master = MasterNode("master", MockedTransport(), [f"s{i}" for i in range(secondaries)])
        assert master.quorum == quorum


async def test_one_secondary_down_keeps_the_quorum(start_cluster):
    """2 of 3 nodes are a majority: appends are still accepted."""
    transport, master, secondary1, _ = await start_cluster(FAST, HEARTBEAT)
    transport.drop_message(master, "secondary2")
    await eventually(lambda: master.health()["secondaries"]["secondary2"]["status"] == "unhealthy")

    assert mode(master) == "read-write"
    await master.append("m1", w=2)
    assert texts(secondary1) == ["m1"]


@pytest.mark.parametrize("w", [1, 2, 3, None])
async def test_no_quorum_rejects_every_append(start_cluster, w):
    """Both secondaries down: only 1 of 3 nodes, so even w=1 is rejected."""
    transport, master, _, _ = await start_cluster(FAST, HEARTBEAT)
    await master.append("m1", w=3)
    transport.drop_message(master, "secondary1")
    transport.drop_message(master, "secondary2")
    await eventually(lambda: mode(master) == "read-only")

    with pytest.raises(NoQuorumError, match="read-only"):
        await master.append("m2", w=w)
    assert texts(master) == ["m1"], "a rejected message is not written"
    assert transport.sent[("master", "secondary1", "m2")] == 0


async def test_writes_resume_when_the_quorum_is_back(start_cluster):
    transport, master, secondary1, _ = await start_cluster(FAST, HEARTBEAT)
    transport.drop_message(master, "secondary1")
    transport.drop_message(master, "secondary2")
    await eventually(lambda: mode(master) == "read-only")

    transport.remove_drop(master, "secondary1")  # one secondary back: 2 of 3
    await eventually(lambda: mode(master) == "read-write", timeout=0.5)
    await master.append("m1", w=2)
    assert texts(secondary1) == ["m1"]


async def test_read_only_over_http(start_cluster):
    transport, master, _, _ = await start_cluster(FAST, HEARTBEAT)
    await master.append("m1", w=3)
    transport.drop_message(master, "secondary1")
    transport.drop_message(master, "secondary2")
    await eventually(lambda: mode(master) == "read-only")

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_master_app(master)),
                                 base_url="http://master") as client:
        response = await client.post("/messages", json={"message": "m2", "w": 1})
        assert response.status_code == 503
        assert "no quorum (1 of 3 nodes available, 2 needed)" in response.json()["detail"]
        assert (await client.get("/messages")).json() == [{"id": 1, "message": "m1"}]
        health = (await client.get("/health")).json()
        assert (health["mode"], health["available_nodes"], health["quorum"]) == ("read-only", 1, 2)
        # Validation still comes first: a bad w is a 422, not a 503.
        assert (await client.post("/messages", json={"message": "m", "w": 9})).status_code == 422


async def test_without_heartbeats_the_master_stays_read_write():
    transport = MockedTransport()
    transport.register(SecondaryNode("secondary1"))
    master = MasterNode("master", transport, ["secondary1", "secondary2"], retry=FAST)
    transport.drop_message(master, "secondary1")
    transport.drop_message(master, "secondary2")
    assert mode(master) == "read-write"
    await master.append("m1", w=1)  # nothing to judge reachability by
    await master.close()
