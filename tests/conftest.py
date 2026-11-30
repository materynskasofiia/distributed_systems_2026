from __future__ import annotations

from typing import Optional

import pytest

from replicated_log.core.health import HeartbeatPolicy
from replicated_log.core.retry import RetryPolicy
from tests.helpers import make_cluster


@pytest.fixture
def cluster():
    """Master + 2 secondaries wired through a MockedTransport.

    Iterations 1-2 assume a perfect network where slow just means slow, so the attempt
    timeout is far above any delay they use (up to 6s) and no retries kick in.
    """
    return make_cluster(RetryPolicy(attempt_timeout=30))


@pytest.fixture
async def start_cluster():
    """Like make_cluster, but with heartbeats running; stops them after the test.

    Usage: transport, master, s1, s2 = await start_cluster(retry, heartbeat)
    """
    masters = []

    async def start(retry: RetryPolicy, heartbeat: Optional[HeartbeatPolicy]):
        transport, master, secondary1, secondary2 = make_cluster(retry, heartbeat)
        await master.start()
        masters.append(master)
        return transport, master, secondary1, secondary2

    yield start
    for master in masters:
        await master.close()
