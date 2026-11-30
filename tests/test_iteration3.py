"""Iteration 3, core: retries, timeouts, deduplication, total order and catch-up."""
from __future__ import annotations

import asyncio
import itertools

import pytest

from replicated_log.core.master import MasterNode
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.secondary import SecondaryNode
from replicated_log.core.transport import PermanentDeliveryError
from tests.harness.mocked_transport import MockedTransport
from tests.helpers import TOLERANCE, eventually, make_cluster, record_arrivals, texts, timed

# Fast timings so the suite stays quick; the Docker e2e script uses realistic ones.
# The timeout grows only to 0.6s, so a delay of 1s keeps every attempt timing out.
FAST = RetryPolicy(attempt_timeout=0.3, max_attempt_timeout=0.6, initial_delay=0.1, max_delay=0.4)


async def test_retry_delivers_once_the_link_is_back():
    """Task test 1: a dropped message is re-sent until it gets through."""
    transport, master, secondary1, secondary2 = make_cluster(FAST)
    transport.drop_message(master, secondary1)

    _, elapsed = await timed(master.append("m1", w=1))  # w=1: don't block on S1
    assert elapsed < TOLERANCE
    await asyncio.sleep(1.5)
    assert texts(secondary1) == []
    assert transport.sent[("master", "secondary1", "m1")] >= 3, "m1 must be retried"

    transport.remove_drop(master, secondary1)
    await eventually(lambda: texts(secondary1) == ["m1"])
    assert texts(secondary2) == ["m1"]


async def test_retry_with_slow_secondary_stores_the_message_once():
    """Task test 2: a delay longer than the attempt timeout makes the master re-send;
    every copy eventually arrives, but the secondary stores the message once."""
    transport, master, secondary1, secondary2 = make_cluster(FAST)
    await master.append("m1", w=3)
    arrivals = record_arrivals(secondary2)

    transport.set_delay(master, secondary2, 1.0)  # > 0.3s attempt timeout
    await master.append("m2", w=1)
    await asyncio.sleep(1.5)
    transport.remove_delay(master, secondary2)

    await eventually(lambda: texts(secondary2) == ["m1", "m2"])
    await asyncio.sleep(1.2)  # let every delayed copy land
    assert arrivals.count("m2") >= 2, "the retries must really deliver duplicates"
    assert texts(secondary2) == ["m1", "m2"], "only one m2"


async def test_total_order_waits_for_the_retried_message():
    """Task test 3: m3 is lost, m4 gets through - S1 must not show m4 before m3."""
    retry = RetryPolicy(attempt_timeout=0.3, max_attempt_timeout=0.3, initial_delay=1.0, max_delay=1.0)
    transport, master, secondary1, _ = make_cluster(retry)
    arrivals = record_arrivals(secondary1)

    await master.append("m1", w=1)
    await master.append("m2", w=1)
    await eventually(lambda: texts(secondary1) == ["m1", "m2"])

    transport.drop_message(master, secondary1)
    await master.append("m3", w=1)  # lost; re-sent after the retry interval
    await asyncio.sleep(0.1)
    transport.remove_drop(master, secondary1)
    await master.append("m4", w=1)  # delivered right away

    await eventually(lambda: "m4" in arrivals)
    assert texts(secondary1) == ["m1", "m2"], "m4 arrived but must stay hidden until m3 does"
    await eventually(lambda: texts(secondary1) == ["m1", "m2", "m3", "m4"], timeout=3)


async def test_self_check_acceptance():
    """The task's self-check: M + S1 running, S2 not started yet; then start S2."""
    transport, master, _, secondary2 = make_cluster(FAST)
    transport.drop_message(master, secondary2)  # S2 not started: nothing reaches it
    all_four = ["Msg1", "Msg2", "Msg3", "Msg4"]

    _, elapsed = await timed(master.append("Msg1", w=1))
    assert elapsed < TOLERANCE
    _, elapsed = await timed(master.append("Msg2", w=2))
    assert elapsed < TOLERANCE, "w=2 is satisfied by S1"
    msg3 = asyncio.ensure_future(master.append("Msg3", w=3))
    await asyncio.sleep(0.05)  # let Msg3 start, so it gets id 3 and Msg4 id 4
    _, elapsed = await timed(master.append("Msg4", w=1))
    assert elapsed < TOLERANCE, "parallel clients must not be blocked by Msg3"

    await asyncio.sleep(1.0)
    assert not msg3.done(), "w=3 must wait while S2 is down"
    assert texts(secondary2) == []

    transport.remove_drop(master, secondary2)  # start S2
    await asyncio.wait_for(msg3, timeout=2)
    assert texts(master) == all_four
    await eventually(lambda: texts(secondary2) == all_four)


async def test_restarted_secondary_catches_up():
    """A secondary that restarts loses its in-memory log; the new boot id in its next
    ACK makes the master resend everything."""
    transport, master, _, _ = make_cluster(FAST)
    await master.append("m1", w=3)
    await master.append("m2", w=3)

    restarted = SecondaryNode("secondary2")  # same id, empty log, new boot id
    transport.register(restarted)
    assert texts(restarted) == []

    await master.append("m3", w=3)
    await eventually(lambda: texts(restarted) == ["m1", "m2", "m3"])


class RejectingTransport(MockedTransport):
    async def replicate(self, source, target, message):
        if target == "secondary1":
            self.sent[(source, target, message.text)] += 1
            raise PermanentDeliveryError("rejected")
        return await super().replicate(source, target, message)


async def test_permanent_rejection_is_not_retried():
    transport = RejectingTransport()
    for node in (SecondaryNode("secondary1"), SecondaryNode("secondary2")):
        transport.register(node)
    master = MasterNode("master", transport, ["secondary1", "secondary2"], retry=FAST)

    with pytest.raises(PermanentDeliveryError):
        await master.append("m1", w=3)
    await asyncio.sleep(0.5)
    assert transport.sent[("master", "secondary1", "m1")] == 1


async def test_close_stops_retrying():
    transport, master, secondary1, _ = make_cluster(FAST)
    transport.drop_message(master, secondary1)
    await master.append("m1", w=1)
    await asyncio.sleep(0.5)

    await master.close()
    attempts = transport.sent[("master", "secondary1", "m1")]
    await asyncio.sleep(0.8)
    assert transport.sent[("master", "secondary1", "m1")] == attempts


async def test_adaptive_timeout_bounds_copies_to_a_slow_secondary():
    """A secondary that is alive but slower than the first timeout: each attempt waits
    twice as long, so the third one (1.2s) outlasts the 1s delay and succeeds."""
    retry = RetryPolicy(attempt_timeout=0.3, max_attempt_timeout=5, initial_delay=0.1, max_delay=0.1)
    transport, master, _, secondary2 = make_cluster(retry)
    transport.set_delay(master, secondary2, 1.0)

    await master.append("m1", w=3)  # returns once the third attempt is ACKed
    assert transport.sent[("master", "secondary2", "m1")] == 3
    assert texts(secondary2) == ["m1"]


def test_backoff_grows_with_jitter_and_is_capped():
    policy = RetryPolicy(initial_delay=1, max_delay=4)
    pauses = list(itertools.islice(policy.delays(), 6))
    for pause, base in zip(pauses, [1, 2, 4, 4, 4, 4]):
        assert base / 2 <= pause <= base


def test_attempt_timeout_doubles_and_is_capped():
    policy = RetryPolicy(attempt_timeout=0.5, max_attempt_timeout=3)
    assert list(itertools.islice(policy.attempt_timeouts(), 5)) == [0.5, 1, 2, 3, 3]
