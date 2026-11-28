"""Iteration 1: blocking, parallel replication to all secondaries."""
from __future__ import annotations

import asyncio
import time

import pytest

from replicated_log.core.master import MasterNode
from replicated_log.core.secondary import SecondaryNode
from tests.harness.mocked_transport import MockedTransport

TOLERANCE = 0.5  # seconds of scheduling slack allowed on top of the expected delay


def texts(node) -> list:
    return [m.text for m in node.list_messages()]


async def timed(coro):
    started = time.monotonic()
    result = await coro
    return result, time.monotonic() - started


@pytest.fixture
def cluster():
    transport = MockedTransport()
    secondary1 = SecondaryNode("secondary1")
    secondary2 = SecondaryNode("secondary2")
    transport.register(secondary1)
    transport.register(secondary2)
    master = MasterNode("master", transport, [secondary1.node_id, secondary2.node_id])
    return transport, master, secondary1, secondary2


async def test_harness_scenario_from_task(cluster):
    """The scenario from the task description, step by step."""
    transport, master, secondary1, secondary2 = cluster

    transport.set_delay(master, secondary1, 5)
    _, elapsed = await timed(master.append("m1"))
    assert 5 <= elapsed < 5 + TOLERANCE, "m1 must block until the slow secondary ACKs"
    assert texts(master) == ["m1"]

    # secondary1 still has 5s, secondary2 gets 6s. Parallel replication -> ~6s;
    # sequential replication would take ~11s.
    transport.set_delay(master, secondary2, 6)
    _, elapsed = await timed(master.append("m2"))
    assert 6 <= elapsed < 6 + TOLERANCE, f"expected ~6s (parallel), got {elapsed:.2f}s"
    assert texts(master) == ["m1", "m2"]

    transport.remove_delay(master, secondary1)
    transport.remove_delay(master, secondary2)
    _, elapsed = await timed(master.append("m3"))
    assert elapsed < TOLERANCE, "without delays the append must not block"
    assert texts(master) == ["m1", "m2", "m3"]

    assert texts(secondary1) == ["m1", "m2", "m3"]
    assert texts(secondary2) == ["m1", "m2", "m3"]


async def test_append_returns_only_after_all_acks(cluster):
    transport, master, secondary1, secondary2 = cluster
    transport.set_delay(master, secondary2, 1)

    task = asyncio.ensure_future(master.append("m1"))
    await asyncio.sleep(0.3)
    # Fast secondary already has it, slow one does not, client is still waiting.
    assert texts(secondary1) == ["m1"]
    assert texts(secondary2) == []
    assert not task.done()

    await task
    assert texts(secondary2) == ["m1"]


async def test_concurrent_clients_are_not_serialized(cluster):
    """Two clients appending at the same time wait ~1 delay in total, not 2."""
    transport, master, secondary1, secondary2 = cluster
    transport.set_delay(master, secondary1, 1)

    _, elapsed = await timed(asyncio.gather(master.append("a"), master.append("b")))
    assert elapsed < 1 + TOLERANCE
    assert texts(master) == ["a", "b"]
    assert texts(secondary1) == ["a", "b"]
    assert texts(secondary2) == ["a", "b"]


async def test_master_assigns_sequential_ids(cluster):
    _, master, secondary1, _ = cluster
    for text in ["x", "x", "y"]:  # duplicates by text are distinct messages
        await master.append(text)
    assert [m.id for m in master.list_messages()] == [1, 2, 3]
    assert [(m.id, m.text) for m in secondary1.list_messages()] == [(1, "x"), (2, "x"), (3, "y")]


async def test_secondary_keeps_master_order_and_ignores_redelivery():
    """Arrival order doesn't matter: messages are listed by the master's id."""
    from replicated_log.core.models import Message

    secondary = SecondaryNode("s")
    for msg in [Message(2, "b"), Message(1, "a"), Message(3, "c"), Message(2, "b")]:
        await secondary.receive(msg)
    assert [(m.id, m.text) for m in secondary.list_messages()] == [(1, "a"), (2, "b"), (3, "c")]
