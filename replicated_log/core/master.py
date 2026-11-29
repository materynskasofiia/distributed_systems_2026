from __future__ import annotations

import asyncio
import logging
import time
from typing import Iterable, List, Optional, Sequence, Set

from replicated_log.core.models import Message
from replicated_log.core.transport import Transport


async def wait_for_acks(tasks: Sequence["asyncio.Future[None]"], needed: int) -> None:
    """Block until `needed` of the replication tasks have completed (ACKed).

    Whichever tasks finish first count - we don't wait for specific secondaries.
    A failed delivery only fails the wait once `needed` ACKs can no longer be reached
    (e.g. with w=2, one secondary failing is fine as long as another one ACKs).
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

    def __init__(self, node_id: str, transport: Transport, secondaries: Iterable[str]) -> None:
        self.node_id = node_id
        self.transport = transport
        self.secondaries: List[str] = list(secondaries)
        self._messages: List[Message] = []
        # The event loop only keeps weak references to tasks. Replication that nobody
        # awaits any more (w < all) must be referenced here, or it could be
        # garbage-collected mid-flight.
        self._replications: Set["asyncio.Task[None]"] = set()
        self._log = logging.getLogger(f"replicated_log.master[{node_id}]")

    @property
    def max_write_concern(self) -> int:
        """The master itself plus every secondary."""
        return 1 + len(self.secondaries)

    async def append(self, text: str, w: Optional[int] = None) -> Message:
        """Append `text` and return once `w` nodes (the master included) have it.

        w=1: master only, replication continues in the background.
        w=2: master + the first secondary to ACK.  None: all nodes (iteration 1 behaviour).
        """
        if w is None:
            w = self.max_write_concern
        if not 1 <= w <= self.max_write_concern:
            raise ValueError(f"w must be between 1 and {self.max_write_concern}, got {w}")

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

    def _start_replication(self, secondary: str, message: Message) -> "asyncio.Task[None]":
        task = asyncio.ensure_future(self._replicate_to(secondary, message))
        self._replications.add(task)
        task.add_done_callback(self._replication_finished)
        return task

    def _replication_finished(self, task: "asyncio.Task[None]") -> None:
        self._replications.discard(task)
        # Mark a failure as handled: _replicate_to already logged it, and with w < all
        # nobody else may ever await this task.
        if not task.cancelled():
            task.exception()

    async def _replicate_to(self, secondary: str, message: Message) -> None:
        started = time.monotonic()
        self._log.info("-> %s: sending #%d", secondary, message.id)
        try:
            await self.transport.replicate(self.node_id, secondary, message)
        except Exception:
            self._log.exception("-> %s: replication of #%d failed", secondary, message.id)
            raise
        self._log.info("<- %s: ACK for #%d after %.2fs",
                       secondary, message.id, time.monotonic() - started)
