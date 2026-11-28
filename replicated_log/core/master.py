from __future__ import annotations

import asyncio
import logging
import time
from typing import Iterable, List, Sequence

from replicated_log.core.models import Message
from replicated_log.core.transport import Transport


async def wait_for_acks(tasks: Sequence["asyncio.Future[None]"], needed: int) -> None:
    """Block until `needed` of the replication tasks have completed (ACKed).

    Tasks that are still running when we return are NOT cancelled - they keep
    replicating in the background. Iteration 1 always waits for all of them;
    iteration 2 (write concern) will pass `w - 1`.
    """
    if needed <= 0:
        return
    acked = 0
    for next_done in asyncio.as_completed(tasks):
        await next_done  # re-raises if that delivery failed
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
        self._log = logging.getLogger(f"replicated_log.master[{node_id}]")

    async def append(self, text: str) -> Message:
        # No lock needed: there is no `await` between assigning the id and appending,
        # so on the single-threaded event loop this step is atomic. Concurrent clients
        # are only serialized here, never while waiting for replication.
        message = Message(id=len(self._messages) + 1, text=text)
        self._messages.append(message)
        self._log.info("appended #%d %r, replicating to %d secondaries",
                       message.id, text, len(self.secondaries))

        started = time.monotonic()
        # One task per secondary, all started at once: replication runs in parallel,
        # so the total wait is the slowest secondary, not the sum of all of them.
        tasks = [asyncio.ensure_future(self._replicate_to(sid, message)) for sid in self.secondaries]
        await wait_for_acks(tasks, needed=len(tasks))
        self._log.info("#%d acknowledged by all secondaries in %.2fs",
                       message.id, time.monotonic() - started)
        return message

    def list_messages(self) -> List[Message]:
        return list(self._messages)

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
