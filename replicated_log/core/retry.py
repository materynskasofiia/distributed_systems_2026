from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Iterator


@dataclass(frozen=True)
class RetryPolicy:
    """How the master retries a delivery to a secondary.

    Retries are unlimited: a message is retried until the secondary ACKs it. Each
    attempt is bounded by `attempt_timeout` - a secondary that doesn't answer in time
    counts as a failed attempt (it may still have received the message; deduplication
    on the secondary makes the re-send harmless).
    """

    attempt_timeout: float = 5.0  # seconds to wait for one ACK; never infinite
    initial_delay: float = 0.5    # pause before the first retry
    max_delay: float = 10.0       # cap for the growing pause
    multiplier: float = 2.0

    def delays(self) -> Iterator[float]:
        """Endless pauses between attempts: exponential backoff with jitter.

        The base doubles (0.5, 1, 2, 4, ... capped at max_delay) and each pause is a
        random value between half the base and the base, so retries from many messages
        don't all fire at the same moment (a "retry storm").
        """
        base = self.initial_delay
        while True:
            yield random.uniform(base / 2, base)
            base = min(base * self.multiplier, self.max_delay)
