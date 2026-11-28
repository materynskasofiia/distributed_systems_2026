from __future__ import annotations

import asyncio
import bisect
import logging
from typing import Dict, List

from replicated_log.core.models import Message


class SecondaryNode:
    """Read-only replica: stores what the master sends and lists it."""

    def __init__(self, node_id: str, delay: float = 0.0) -> None:
        self.node_id = node_id
        # Artificial processing delay (seconds) before the ACK, used to show that
        # replication on the master is blocking.
        self.delay = delay
        # Keyed by message id, so a re-delivered message is not stored twice, plus the
        # ids kept sorted on insert: reads follow the master's order regardless of
        # arrival order, without re-sorting on every GET.
        self._messages: Dict[int, Message] = {}
        self._ordered_ids: List[int] = []
        self._log = logging.getLogger(f"replicated_log.secondary[{node_id}]")

    async def receive(self, message: Message) -> None:
        self._log.info("received #%d %r", message.id, message.text)
        if self.delay > 0:
            self._log.info("sleeping %.1fs before ACK for #%d", self.delay, message.id)
            await asyncio.sleep(self.delay)
        if message.id not in self._messages:
            self._messages[message.id] = message
            bisect.insort(self._ordered_ids, message.id)
        self._log.info("stored #%d, sending ACK", message.id)

    def list_messages(self) -> List[Message]:
        return [self._messages[i] for i in self._ordered_ids]
