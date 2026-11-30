from __future__ import annotations

import asyncio
import time
from typing import Callable, Optional

from replicated_log.core.health import HeartbeatPolicy
from replicated_log.core.master import MasterNode
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.secondary import SecondaryNode
from tests.harness.mocked_transport import MockedTransport

TOLERANCE = 0.5  # seconds of scheduling slack allowed on top of an expected delay


def make_cluster(retry: Optional[RetryPolicy] = None,
                 heartbeat: Optional[HeartbeatPolicy] = None):
    """Master + 2 secondaries wired through a MockedTransport.

    With a heartbeat policy, call `await master.start()` to run the heartbeats and
    `await master.close()` at the end.
    """
    transport = MockedTransport()
    secondary1 = SecondaryNode("secondary1")
    secondary2 = SecondaryNode("secondary2")
    transport.register(secondary1)
    transport.register(secondary2)
    master = MasterNode("master", transport, [secondary1.node_id, secondary2.node_id],
                        retry=retry, heartbeat=heartbeat)
    return transport, master, secondary1, secondary2


def texts(node) -> list:
    return [m.text for m in node.list_messages()]


def record_arrivals(secondary: SecondaryNode) -> list:
    """Return a list that fills with message texts in the order `secondary` receives
    them - including duplicates, which the secondary itself ignores."""
    arrivals = []
    original_receive = secondary.receive

    async def recording_receive(message):
        arrivals.append(message.text)
        return await original_receive(message)

    secondary.receive = recording_receive
    return arrivals


async def timed(coro):
    started = time.monotonic()
    result = await coro
    return result, time.monotonic() - started


async def eventually(check: Callable[[], bool], timeout: float = 2.0) -> None:
    """Wait until `check()` is true, e.g. for background replication to land."""
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(0.01)
