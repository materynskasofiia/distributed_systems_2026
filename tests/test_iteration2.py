"""Iteration 2: write concern (semi-synchronous replication) and total order."""
from __future__ import annotations

import asyncio
import time

import pytest

from replicated_log.core.models import Message
from replicated_log.core.secondary import SecondaryNode
from tests.helpers import TOLERANCE, eventually, texts, timed

SLOW = 2.0  # artificial delay on the slow secondary (the task suggests 5-10s; the e2e script uses 10s)


async def test_acceptance_scenario(cluster):
    """The acceptance test from the task, with S2 slow."""
    transport, master, secondary1, secondary2 = cluster
    transport.set_delay(master, secondary2, SLOW)
    all_four = ["Msg1", "Msg2", "Msg3", "Msg4"]

    _, elapsed = await timed(master.append("Msg1", w=1))
    assert elapsed < TOLERANCE, "w=1: master only, must not wait"

    _, elapsed = await timed(master.append("Msg2", w=2))
    assert elapsed < TOLERANCE, "w=2: S1 is fast, must not wait for S2"

    started = time.monotonic()
    msg3 = asyncio.ensure_future(master.append("Msg3", w=3))  # blocked by S2
    await asyncio.sleep(0.1)

    _, elapsed = await timed(master.append("Msg4", w=1))
    assert elapsed < TOLERANCE, "Msg4 must not be blocked by the pending Msg3"
    assert not msg3.done(), "Msg3 (w=3) must still be waiting for S2"

    # Temporarily inconsistent: master and S1 have everything, S2 nothing yet.
    assert texts(master) == all_four
    await eventually(lambda: texts(secondary1) == all_four)
    assert texts(secondary2) == []

    await msg3
    assert SLOW <= time.monotonic() - started < SLOW + TOLERANCE
    # When Msg3 is ACKed, S2 has at least Msg1..Msg3 - always a prefix of the master's log.
    assert texts(secondary2) in (all_four[:3], all_four)

    # ...and eventually consistent.
    await eventually(lambda: texts(secondary2) == all_four, timeout=SLOW)


async def test_reorder_messages(cluster):
    """The reorder scenario from the task: S1 receives m2 before m1 but lists m1, m2."""
    transport, master, secondary1, secondary2 = cluster
    arrivals = []
    original_receive = secondary1.receive

    async def recording_receive(message):
        arrivals.append(message.text)
        await original_receive(message)

    secondary1.receive = recording_receive

    transport.reorder_messages(master, secondary1, messages_count=2)
    # w=1: S1 doesn't ACK m1 until m2 arrives, so waiting for it would never finish.
    await master.append("m1", w=1)
    await master.append("m2", w=1)

    await eventually(lambda: len(arrivals) == 2)
    assert arrivals == ["m2", "m1"], "the harness must really reorder"
    assert texts(secondary1) == ["m1", "m2"]
    await eventually(lambda: texts(secondary2) == ["m1", "m2"])


@pytest.mark.parametrize("slow", ["secondary1", "secondary2"])
async def test_w2_returns_after_the_fastest_secondary(cluster, slow):
    transport, master, *_ = cluster
    transport.set_delay(master, slow, 1)

    _, elapsed = await timed(master.append("fast", w=2))
    assert elapsed < TOLERANCE, f"w=2 must not wait for the slow {slow}"

    _, elapsed = await timed(master.append("all", w=3))
    assert 1 <= elapsed < 1 + TOLERANCE, "w=3 waits for both"


async def test_w1_replicates_in_the_background(cluster):
    transport, master, secondary1, secondary2 = cluster
    transport.set_delay(master, secondary1, 0.5)
    transport.set_delay(master, secondary2, 0.5)

    _, elapsed = await timed(master.append("m1", w=1))
    assert elapsed < 0.1
    assert texts(master) == ["m1"]
    assert texts(secondary1) == texts(secondary2) == []
    await eventually(lambda: texts(secondary1) == texts(secondary2) == ["m1"])


@pytest.mark.parametrize("w", [0, -1, 4])
async def test_invalid_write_concern_is_rejected(cluster, w):
    _, master, *_ = cluster
    with pytest.raises(ValueError):
        await master.append("m", w=w)
    assert master.list_messages() == [], "a rejected append must not be stored"


async def test_secondary_hides_messages_after_a_gap():
    """With 1 and 3 received, only 1 is listed until 2 arrives."""
    secondary = SecondaryNode("s")
    await secondary.receive(Message(1, "m1"))
    await secondary.receive(Message(3, "m3"))
    assert [m.text for m in secondary.list_messages()] == ["m1"]

    await secondary.receive(Message(2, "m2"))
    assert [m.text for m in secondary.list_messages()] == ["m1", "m2", "m3"]
