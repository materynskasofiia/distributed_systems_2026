"""Iteration 3, heartbeats: Healthy -> Suspected -> Unhealthy, parked retries,
catch-up of an idle restarted secondary, and GET /health."""
from __future__ import annotations

import asyncio

import httpx
import pytest

from replicated_log.core.health import HeartbeatPolicy, Status
from replicated_log.core.master import MasterNode
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.secondary import SecondaryNode
from replicated_log.http.apps import create_master_app, create_secondary_app
from replicated_log.http.http_transport import HttpTransport
from tests.helpers import TOLERANCE, eventually, make_cluster, texts, timed

FAST = RetryPolicy(attempt_timeout=0.3, initial_delay=0.1, max_delay=0.4)
# Unhealthy after 3 missed heartbeats, i.e. after ~0.3-0.4s of silence.
HEARTBEAT = HeartbeatPolicy(interval=0.1, timeout=0.1, unhealthy_after=3)


@pytest.fixture
async def start_cluster():
    """Like make_cluster, but with heartbeats running; stops them after the test."""
    masters = []

    async def start(retry=FAST, heartbeat=HEARTBEAT):
        transport, master, secondary1, secondary2 = make_cluster(retry, heartbeat)
        await master.start()
        masters.append(master)
        return transport, master, secondary1, secondary2

    yield start
    for master in masters:
        await master.close()


def status(master: MasterNode, secondary: str) -> str:
    return master.health()["secondaries"][secondary]["status"]


async def test_lost_heartbeats_make_a_secondary_suspected_then_unhealthy(start_cluster):
    transport, master, _, _ = await start_cluster()
    await eventually(lambda: status(master, "secondary1") == "healthy")

    transport.drop_message(master, "secondary1")
    seen = []
    while not seen or seen[-1] != "unhealthy":
        current = status(master, "secondary1")
        if not seen or seen[-1] != current:
            seen.append(current)
        assert len(seen) <= 3, seen
        await asyncio.sleep(0.01)
    assert seen == ["healthy", "suspected", "unhealthy"]
    assert status(master, "secondary2") == "healthy"

    transport.remove_drop(master, "secondary1")
    await eventually(lambda: status(master, "secondary1") == "healthy", timeout=0.5)
    assert master.health()["secondaries"]["secondary1"]["missed_heartbeats"] == 0


async def test_slow_secondary_stays_healthy(start_cluster):
    """Slow is not dead: the replication delay doesn't apply to heartbeats."""
    transport, master, secondary1, _ = await start_cluster()
    transport.set_delay(master, secondary1, 1.0)
    await master.append("m1", w=1)
    for _ in range(10):
        await asyncio.sleep(0.1)
        assert status(master, "secondary1") == "healthy"
    await eventually(lambda: texts(secondary1) == ["m1"])


async def test_retries_are_parked_while_unhealthy(start_cluster):
    transport, master, secondary1, secondary2 = await start_cluster()
    transport.drop_message(master, secondary1)
    await master.append("m1", w=1)

    await eventually(lambda: status(master, "secondary1") == "unhealthy")
    await asyncio.sleep(FAST.attempt_timeout + 0.1)  # let the attempt in progress time out
    attempts = transport.sent[("master", "secondary1", "m1")]
    await asyncio.sleep(1.0)  # would be several retries if they weren't parked
    assert transport.sent[("master", "secondary1", "m1")] == attempts, "no retries while unhealthy"
    assert master.health()["secondaries"]["secondary1"]["pending_messages"] == 1

    transport.remove_drop(master, secondary1)
    # Wakes on the first answered heartbeat, with a fresh backoff - not after a long pause.
    _, elapsed = await timed(eventually(lambda: texts(secondary1) == ["m1"]))
    assert elapsed < TOLERANCE
    assert texts(secondary2) == ["m1"]


async def test_write_concern_waits_through_an_outage(start_cluster):
    """A w=3 append waits (parked) while S2 is unhealthy and returns once it is back."""
    transport, master, _, secondary2 = await start_cluster()
    transport.drop_message(master, secondary2)
    append = asyncio.ensure_future(master.append("m1", w=3))

    await eventually(lambda: status(master, "secondary2") == "unhealthy")
    await asyncio.sleep(0.5)
    assert not append.done()

    transport.remove_drop(master, secondary2)
    await asyncio.wait_for(append, timeout=TOLERANCE)
    assert texts(secondary2) == ["m1"]


async def test_idle_restarted_secondary_catches_up_through_heartbeats(start_cluster):
    """No new write needed: the heartbeat carries the new boot_id."""
    transport, master, _, _ = await start_cluster()
    await master.append("m1", w=3)
    await master.append("m2", w=3)

    restarted = SecondaryNode("secondary2")  # same id, empty memory, new boot_id
    transport.register(restarted)
    await eventually(lambda: texts(restarted) == ["m1", "m2"], timeout=1.0)
    assert texts(master) == ["m1", "m2"]


async def test_health_without_heartbeats_is_unknown():
    _, master, _, _ = make_cluster(FAST)
    assert master.health() == {"secondaries": {
        "secondary1": {"status": "unknown", "pending_messages": 0},
        "secondary2": {"status": "unknown", "pending_messages": 0},
    }}


async def test_health_endpoints_over_http():
    s1, s2 = "http://secondary1", "http://secondary2"
    secondary1 = SecondaryNode("secondary1")

    def unreachable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    network = httpx.AsyncClient(mounts={
        s1: httpx.ASGITransport(app=create_secondary_app(secondary1)),
        s2: httpx.MockTransport(unreachable),
    })
    transport = HttpTransport(client=network)
    master = MasterNode("master", transport, [s1, s2], retry=FAST, heartbeat=HEARTBEAT)
    await master.start()  # ASGITransport doesn't run the app's lifespan
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_secondary_app(secondary1)),
                                     base_url="http://s") as client:
            assert (await client.get("/health")).json() == {"status": "ok",
                                                            "boot_id": secondary1.boot_id}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_master_app(master)),
                                     base_url="http://master") as client:
            async def report():
                return (await client.get("/health")).json()["secondaries"]

            for _ in range(100):
                if (await report())[s2]["status"] == Status.UNHEALTHY.value:
                    break
                await asyncio.sleep(0.02)
            body = await report()
            assert body[s1]["status"] == "healthy"
            assert body[s1]["missed_heartbeats"] == 0
            assert body[s2]["status"] == "unhealthy"
            assert body[s2]["last_heartbeat_ago"] is None  # never answered
    finally:
        await master.close()
        await transport.aclose()
