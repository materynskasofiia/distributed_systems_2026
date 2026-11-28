from __future__ import annotations

from typing import Protocol

from replicated_log.core.models import Message


class Transport(Protocol):
    """How the master delivers a message to a secondary.

    `replicate` returns once the secondary has acknowledged (ACK) the message and raises
    if delivery failed. Production code uses HttpTransport; tests plug in a
    MockedTransport that can inject network faults (delays for now).
    """

    async def replicate(self, source: str, target: str, message: Message) -> None:
        ...
