from __future__ import annotations

import pytest

from replicated_log.core.retry import RetryPolicy
from tests.helpers import make_cluster


@pytest.fixture
def cluster():
    """Master + 2 secondaries wired through a MockedTransport.

    Iterations 1-2 assume a perfect network where slow just means slow, so the attempt
    timeout is far above any delay they use (up to 6s) and no retries kick in.
    """
    return make_cluster(RetryPolicy(attempt_timeout=30))
