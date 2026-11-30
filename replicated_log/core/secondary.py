from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Dict, List

from replicated_log.core.models import Ack, Message


class SecondaryNode:
    """Read-only replica: stores what the master sends and lists it in total order."""

    def __init__(self, node_id: str, delay: float = 0.0) -> None:
        self.node_id = node_id
        # New on every start. The log lives in memory, so a restarted secondary is empty;
        # the changed boot_id in its ACKs tells the master to resend everything.
        self.boot_id = uuid.uuid4().hex
        # Artificial processing delay (seconds) before the ACK, used to show that
        # replication on the master is blocking.
        self.delay = delay
        # Every received message, keyed by the master's sequence number (1, 2, 3, ...).
        # Keying by id also means a re-delivered message is not stored twice.
        self._messages: Dict[int, Message] = {}
        # Messages 1.._visible_upto have all arrived and are listed. Anything above it
        # arrived early (out of order) and stays hidden until the gap before it is filled:
        # with 1, 2, 4 received, only 1, 2 are listed until 3 arrives.
        self._visible_upto = 0
        self._log = logging.getLogger(f"replicated_log.secondary[{node_id}]")

    async def receive(self, message: Message) -> Ack:
        self._log.info("received #%d %r", message.id, message.text)
        if self.delay > 0:
            self._log.info("sleeping %.1fs before ACK for #%d", self.delay, message.id)
            await asyncio.sleep(self.delay)

        if message.id in self._messages:
            self._log.info("#%d already stored, ignoring duplicate", message.id)
        else:
            self._messages[message.id] = message
            while self._visible_upto + 1 in self._messages:
                self._visible_upto += 1
            if message.id > self._visible_upto:
                self._log.info("#%d arrived out of order, hidden until #%d arrives",
                               message.id, self._visible_upto + 1)
        self._log.info("stored #%d (visible up to #%d), sending ACK", message.id, self._visible_upto)
        return Ack(message_id=message.id, boot_id=self.boot_id)

    def list_messages(self) -> List[Message]:
        return [self._messages[i] for i in range(1, self._visible_upto + 1)]
