from __future__ import annotations

import asyncio
import time
from typing import Callable

TOLERANCE = 0.5  # seconds of scheduling slack allowed on top of an expected delay


def texts(node) -> list:
    return [m.text for m in node.list_messages()]


async def timed(coro):
    started = time.monotonic()
    result = await coro
    return result, time.monotonic() - started


async def eventually(check: Callable[[], bool], timeout: float = 2.0) -> None:
    """Wait until `check()` is true, e.g. for background replication to land."""
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(0.01)
