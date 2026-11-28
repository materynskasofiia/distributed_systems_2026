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
