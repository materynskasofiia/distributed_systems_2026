from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from replicated_log.core.health import HealthMonitor, HeartbeatPolicy, Status
from replicated_log.core.models import Message
from replicated_log.core.retry import RetryPolicy
from replicated_log.core.transport import PermanentDeliveryError, Transport


class NoQuorumError(Exception):
    """The master can't reach a majority of nodes, so it is read-only and rejects appends."""


async def wait_for_acks(tasks: Sequence["asyncio.Future[None]"], needed: int) -> None:
    """Block until `needed` of the replication tasks have completed (ACKed).

    Whichever tasks finish first count - we don't wait for specific secondaries.
    Temporary failures are retried inside the tasks, so a task only fails on a
    permanent error; that fails the wait once `needed` ACKs can no longer be reached.
    Tasks still running when we return are NOT cancelled: they keep replicating in
    the background.
    """
    if needed <= 0:
        return
    allowed_failures = len(tasks) - needed
    acked = failed = 0
    for next_done in asyncio.as_completed(tasks):
        try:
            await next_done
        except Exception:
            failed += 1
            if failed > allowed_failures:
                raise  # not enough secondaries left to satisfy the write concern
            continue
        acked += 1
        if acked >= needed:
            return


class MasterNode:
    """Accepts appends, keeps the authoritative log and replicates it to secondaries."""

    def __init__(self, node_id: str, transport: Transport, secondaries: Iterable[str],
                 retry: Optional[RetryPolicy] = None,
                 heartbeat: Optional[HeartbeatPolicy] = None) -> None:
        self.node_id = node_id
        self.transport = transport
        self.secondaries: List[str] = list(secondaries)
        self.retry = retry or RetryPolicy()
        self._messages: List[Message] = []
        # Deliveries in progress, by (secondary, message id). Two jobs: the event loop
        # only keeps weak references to tasks, so replication nobody awaits any more
        # (w < all) must be referenced here or it could be garbage-collected mid-flight;
        # and a catch-up after a restart skips messages that are already on their way.
        self._replications: Dict[Tuple[str, int], "asyncio.Task[None]"] = {}
        # Last boot_id seen from each secondary; a change means it restarted empty.
        self._boot_ids: Dict[str, str] = {}
        # Heartbeats are optional: without a policy (as in the iteration 1-2 tests) every
        # secondary is always treated as reachable. The monitor is created in start().
        self.heartbeat = heartbeat
        self._monitor: Optional[HealthMonitor] = None
        self._closing = False
        self._log = logging.getLogger(f"replicated_log.master[{node_id}]")

    @property
    def max_write_concern(self) -> int:
        """The master itself plus every secondary."""
        return 1 + len(self.secondaries)

    @property
    def quorum(self) -> int:
        """A majority of all nodes, the master included: 2 of 3, 3 of 5, ..."""
        return self.max_write_concern // 2 + 1

    def available_nodes(self) -> int:
        """The master plus every secondary that heartbeats don't report as Unhealthy.

        Without heartbeats there is nothing to judge by, so all nodes count.
        """
        return 1 + sum(not self._is_unhealthy(sid) for sid in self.secondaries)

    @property
    def read_only(self) -> bool:
        return self.available_nodes() < self.quorum

    async def append(self, text: str, w: Optional[int] = None) -> Message:
        """Append `text` and return once `w` nodes (the master included) have it.

        w=1: master only, replication continues in the background.
        w=2: master + the first secondary to ACK.  None: all nodes.
        If a needed secondary is down, this waits (retrying) until it comes back.

        Raises NoQuorumError, whatever `w` is, while fewer than a majority of nodes are
        available: then not even background replication could be counted on, so the
        client is told right away instead of the message being written "into the void".
        """
        if w is None:
            w = self.max_write_concern
        if not 1 <= w <= self.max_write_concern:
            raise ValueError(f"w must be between 1 and {self.max_write_concern}, got {w}")
        if self.read_only:
            self._log.warning("rejecting %r: read-only, %d of %d nodes available, quorum is %d",
                              text, self.available_nodes(), self.max_write_concern, self.quorum)
            raise NoQuorumError(
                f"read-only: no quorum ({self.available_nodes()} of {self.max_write_concern} "
                f"nodes available, {self.quorum} needed); try again later")

        # No lock needed: there is no `await` between assigning the id and appending,
        # so on the single-threaded event loop this step is atomic. Concurrent clients
        # are only serialized here, never while waiting for replication.
        message = Message(id=len(self._messages) + 1, text=text)
        self._messages.append(message)
        needed = w - 1  # the master's own copy is the first "ACK"
        self._log.info("appended #%d %r (w=%d): waiting for %d of %d secondary ACKs",
                       message.id, text, w, needed, len(self.secondaries))

        started = time.monotonic()
        # One task per secondary, all started at once: replication runs in parallel.
        tasks = [self._start_replication(sid, message) for sid in self.secondaries]
        await wait_for_acks(tasks, needed)

        elapsed = time.monotonic() - started
        if needed < len(tasks):
            self._log.info("#%d w=%d: replying after %d ACK(s) in %.2fs, "
                           "replication to the rest continues in the background",
                           message.id, w, needed, elapsed)
        else:
            self._log.info("#%d acknowledged by all secondaries in %.2fs", message.id, elapsed)
        return message

    def list_messages(self) -> List[Message]:
        return list(self._messages)

    async def start(self) -> None:
        """Start the heartbeats (if configured). Called on app startup."""
        if self.heartbeat is not None and self._monitor is None:
            self._monitor = HealthMonitor(self.node_id, self.transport, self.secondaries,
                                          self.heartbeat, on_answer=self._saw_boot_id)
            self._monitor.start()

    def health(self) -> Dict[str, Any]:
        """Each secondary's status, as seen through heartbeats (for GET /health)."""
        pending = Counter(sid for sid, _ in self._replications)  # unACKed, per secondary
        report: Dict[str, Any] = {}
        for sid in self.secondaries:
            entry = {"status": "unknown"} if self._monitor is None else self._monitor.report(sid)
            entry["pending_messages"] = pending[sid]
            report[sid] = entry
        return {
            "mode": "read-only" if self.read_only else "read-write",
            "available_nodes": self.available_nodes(),
            "quorum": self.quorum,
            "secondaries": report,
        }

    async def close(self) -> None:
        """Stop heartbeats and all replication (on shutdown)."""
        # See HealthMonitor.close(): cancel() alone can be swallowed by wait_for() on 3.9.
        self._closing = True
        if self._monitor is not None:
            await self._monitor.close()
            self._monitor = None
        tasks = list(self._replications.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _start_replication(self, secondary: str, message: Message) -> "asyncio.Task[None]":
        key = (secondary, message.id)
        task = asyncio.ensure_future(self._replicate_to(secondary, message))
        self._replications[key] = task
        task.add_done_callback(lambda done: self._replication_finished(done, key))
        return task

    def _replication_finished(self, task: "asyncio.Task[None]", key: Tuple[str, int]) -> None:
        del self._replications[key]
        # Mark a failure as handled: _replicate_to already logged it, and with w < all
        # nobody else may ever await this task.
        if not task.cancelled():
            task.exception()

    def _is_unhealthy(self, secondary: str) -> bool:
        return self._monitor is not None and self._monitor.status(secondary) is Status.UNHEALTHY

    async def _replicate_to(self, secondary: str, message: Message) -> None:
        """Deliver `message` to `secondary`, retrying until it ACKs.

        Each attempt gets a longer timeout than the one before, and the pause between
        attempts grows too (see RetryPolicy). While heartbeats say the secondary is
        Unhealthy, no attempts are made: the retry is parked until a heartbeat is
        answered, then starts over with the shortest timeout and pause.
        """
        started = time.monotonic()
        timeouts, delays = self.retry.attempt_timeouts(), self.retry.delays()
        attempt = 0
        while not self._closing:
            if self._is_unhealthy(secondary):
                self._log.warning("-> %s: unhealthy, parking #%d until heartbeats recover",
                                  secondary, message.id)
                await self._monitor.wait_reachable(secondary)  # type: ignore[union-attr]
                self._log.info("-> %s: reachable again, resuming #%d", secondary, message.id)
                timeouts, delays = self.retry.attempt_timeouts(), self.retry.delays()
            attempt += 1
            timeout = next(timeouts)
            self._log.info("-> %s: sending #%d (attempt %d, timeout %gs)",
                           secondary, message.id, attempt, timeout)
            try:
                ack = await asyncio.wait_for(
                    self.transport.replicate(self.node_id, secondary, message), timeout=timeout)
            except PermanentDeliveryError:
                self._log.exception("-> %s: #%d rejected, not retrying", secondary, message.id)
                raise
            except asyncio.TimeoutError:
                reason = f"no ACK within {timeout:g}s"
            except Exception as error:  # connection refused, DNS failure, HTTP 5xx, ...
                reason = f"{type(error).__name__}: {error}"
            else:
                self._log.info("<- %s: ACK for #%d after %.2fs (attempt %d)",
                               secondary, message.id, time.monotonic() - started, attempt)
                self._saw_boot_id(secondary, ack.boot_id)
                return

            pause = next(delays)
            self._log.warning("-> %s: attempt %d for #%d failed (%s), retrying in %.2fs",
                              secondary, attempt, message.id, reason, pause)
            await asyncio.sleep(pause)

    def _saw_boot_id(self, secondary: str, boot_id: str) -> None:
        """Called with the boot_id from every ACK and heartbeat. A changed one means the
        secondary restarted and lost its log, so resend it everything."""
        known = self._boot_ids.get(secondary)
        self._boot_ids[secondary] = boot_id
        if known is None or known == boot_id:
            return
        missing = [m for m in self._messages if (secondary, m.id) not in self._replications]
        self._log.warning("%s restarted (new boot id), resending %d messages",
                          secondary, len(missing))
        for message in missing:
            self._start_replication(secondary, message)
