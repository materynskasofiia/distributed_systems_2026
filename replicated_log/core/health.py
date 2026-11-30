"""Heartbeats: the master's failure detector for its secondaries.

Every `interval` seconds the master pings each secondary (a cheap request that skips
the replication path, so a slow secondary still answers). Status per secondary:

  Healthy    the last heartbeat was answered
  Suspected  1 .. unhealthy_after-1 heartbeats missed in a row; retries continue
  Unhealthy  unhealthy_after heartbeats missed in a row; retries to it are parked

Any answered heartbeat makes the secondary Healthy again and wakes its parked retries.
"""
from __future__ import annotations

import asyncio
import enum
import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterable, List, Optional

from replicated_log.core.transport import Transport


class Status(str, enum.Enum):
    HEALTHY = "healthy"
    SUSPECTED = "suspected"
    UNHEALTHY = "unhealthy"


@dataclass(frozen=True)
class HeartbeatPolicy:
    interval: float = 1.0  # seconds between heartbeats to one secondary
    timeout: float = 1.0  # seconds to wait for one heartbeat answer
    unhealthy_after: int = 3  # missed heartbeats in a row before Unhealthy


class SecondaryHealth:
    """What the master currently believes about one secondary."""

    def __init__(self, unhealthy_after: int) -> None:
        self._unhealthy_after = unhealthy_after
        self.missed = 0
        self.last_answer: Optional[float] = None  # time.monotonic() of the last answer
        # Set while the secondary is not Unhealthy; parked retries wait on it.
        # Starts set: a secondary is assumed Healthy until heartbeats say otherwise.
        self._reachable = asyncio.Event()
        self._reachable.set()

    @property
    def status(self) -> Status:
        if self.missed == 0:
            return Status.HEALTHY
        if self.missed < self._unhealthy_after:
            return Status.SUSPECTED
        return Status.UNHEALTHY

    def answered(self) -> None:
        self.missed = 0
        self.last_answer = time.monotonic()
        self._reachable.set()

    def missed_one(self) -> None:
        self.missed += 1
        if self.status is Status.UNHEALTHY:
            self._reachable.clear()

    async def wait_reachable(self) -> None:
        await self._reachable.wait()


class HealthMonitor:
    """Runs one heartbeat loop per secondary.

    `on_answer(secondary, boot_id)` is called for every answered heartbeat, so the
    master notices a restarted secondary (new boot_id) even when nobody is writing.
    Must be created inside the running event loop (asyncio.Event on Python 3.9).
    """

    def __init__(self, node_id: str, transport: Transport, secondaries: Iterable[str],
                 policy: HeartbeatPolicy,
                 on_answer: Callable[[str, str], None]) -> None:
        self.node_id = node_id
        self.transport = transport
        self.policy = policy
        self._on_answer = on_answer
        self._secondaries: Dict[str, SecondaryHealth] = {
            sid: SecondaryHealth(policy.unhealthy_after) for sid in secondaries}
        self._tasks: List["asyncio.Task[None]"] = []
        self._closing = False
        self._log = logging.getLogger(f"replicated_log.health[{node_id}]")

    def start(self) -> None:
        self._tasks = [asyncio.ensure_future(self._watch(sid)) for sid in self._secondaries]

    async def close(self) -> None:
        # The flag as well as cancel(): on Python 3.9, wait_for() can swallow a
        # cancellation that lands just as the heartbeat answers, and the loop would go on.
        self._closing = True
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    def status(self, secondary: str) -> Status:
        return self._secondaries[secondary].status

    async def wait_reachable(self, secondary: str) -> None:
        await self._secondaries[secondary].wait_reachable()

    def report(self, secondary: str) -> Dict[str, Any]:
        """One secondary's entry for GET /health."""
        health = self._secondaries[secondary]
        ago = None if health.last_answer is None else round(time.monotonic() - health.last_answer, 2)
        return {"status": health.status.value, "missed_heartbeats": health.missed,
                "last_heartbeat_ago": ago}

    async def _watch(self, secondary: str) -> None:
        health = self._secondaries[secondary]
        while not self._closing:
            started = time.monotonic()
            before = health.status
            try:
                boot_id = await asyncio.wait_for(
                    self.transport.heartbeat(self.node_id, secondary),
                    timeout=self.policy.timeout)
            except asyncio.TimeoutError:
                reason = f"no answer within {self.policy.timeout:g}s"
                health.missed_one()
            except Exception as error:  # connection refused, DNS failure, HTTP 5xx, ...
                reason = f"{type(error).__name__}: {error}"
                health.missed_one()
            else:
                reason = ""
                health.answered()
                self._on_answer(secondary, boot_id)

            if health.status is not before:
                log = self._log.info if health.status is Status.HEALTHY else self._log.warning
                log("%s: %s -> %s%s", secondary, before.value, health.status.value,
                    f" ({reason})" if reason else "")
            await asyncio.sleep(max(0.0, self.policy.interval - (time.monotonic() - started)))
