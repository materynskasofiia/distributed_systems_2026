from __future__ import annotations

from typing import Protocol

from replicated_log.core.models import Ack, Message


class PermanentDeliveryError(Exception):
    """The secondary rejected the message in a way a retry can't fix (e.g. HTTP 4xx).

    Any other exception from a transport is treated as temporary and retried.
    """


class Transport(Protocol):
    """How the master talks to a secondary.

    `replicate` returns the secondary's ACK, or raises if this attempt failed. The master
    adds per-attempt timeouts and retries on top. `heartbeat` is a cheap liveness check
    that returns the secondary's current boot_id. Production code uses HttpTransport;
    tests plug in a MockedTransport that can inject network faults.
    """

    async def replicate(self, source: str, target: str, message: Message) -> Ack:
        ...

    async def heartbeat(self, source: str, target: str) -> str:
        ...
