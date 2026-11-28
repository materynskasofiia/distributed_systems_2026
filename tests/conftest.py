from __future__ import annotations

import pytest

from replicated_log.core.master import MasterNode
from replicated_log.core.secondary import SecondaryNode
from tests.harness.mocked_transport import MockedTransport


@pytest.fixture
def cluster():
    """Master + 2 secondaries wired through a MockedTransport."""
    transport = MockedTransport()
    secondary1 = SecondaryNode("secondary1")
    secondary2 = SecondaryNode("secondary2")
    transport.register(secondary1)
    transport.register(secondary2)
    master = MasterNode("master", transport, [secondary1.node_id, secondary2.node_id])
    return transport, master, secondary1, secondary2
