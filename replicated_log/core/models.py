from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict


@dataclass(frozen=True)
class Message:
    """A log entry. `id` is a sequence number assigned by the master (1, 2, 3, ...)."""

    id: int
    text: str

    def to_dict(self) -> Dict[str, Any]:
        return {"id": self.id, "message": self.text}

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Message":
        return cls(id=int(data["id"]), text=str(data["message"]))


@dataclass(frozen=True)
class Ack:
    """A secondary's confirmation that it stored message `message_id`.

    `boot_id` identifies the secondary's current run (a new random value each time it
    starts). A changed boot_id tells the master the secondary restarted and lost its
    in-memory log, so the master resends it everything.
    """

    message_id: int
    boot_id: str
