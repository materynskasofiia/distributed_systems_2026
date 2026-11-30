from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Iterator


@dataclass(frozen=True)
class RetryPolicy:
    """How the master retries a delivery to a secondary.

    Retries are unlimited: a message is retried until the secondary ACKs it. Each
    attempt is bounded by a timeout - a secondary that doesn't answer in time counts as
    a failed attempt (it may still have received the message; deduplication on the
    secondary makes the re-send harmless).

    The timeout is adaptive: it starts at `attempt_timeout` and grows on every attempt
    (up to `max_attempt_timeout`). A secondary that is alive but slow gets more time on
    each try instead of an ever-growing pile of copies of the same message.
    """

    attempt_timeout: float = 5.0       # timeout of the first attempt, seconds
    max_attempt_timeout: float = 30.0  # cap for the growing timeout
    initial_delay: float = 0.5         # pause before the first retry
    max_delay: float = 10.0            # cap for the growing pause
    multiplier: float = 2.0

    def attempt_timeouts(self) -> Iterator[float]:
        """Endless per-attempt timeouts: 5, 10, 20, 30, 30, ... (with the defaults)."""
        timeout = self.attempt_timeout
        while True:
            yield min(timeout, self.max_attempt_timeout)
            timeout *= self.multiplier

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
