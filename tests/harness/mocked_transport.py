"""Test harness: an in-process Transport that can simulate network faults.

Lives in tests/ on purpose - production code never contains fault-injection logic.
Iteration 1 supports delays; later iterations add reordering and dropping.
"""
from __future__ import annotations

import asyncio
from typing import Dict, Tuple, Union

from replicated_log.core.models import Message
from replicated_log.core.secondary import SecondaryNode

NodeRef = Union[str, object]  # a node object with `.node_id`, or the id itself


def _node_id(node: NodeRef) -> str:
    return getattr(node, "node_id", node)  # type: ignore[return-value]


class MockedTransport:
    def __init__(self) -> None:
        self._nodes: Dict[str, SecondaryNode] = {}
        self._delays: Dict[Tuple[str, str], float] = {}

    def register(self, node: SecondaryNode) -> None:
        self._nodes[node.node_id] = node

    def set_delay(self, source: NodeRef, target: NodeRef, seconds: float) -> None:
        """Delay every message sent from `source` to `target` from now on.

        One direction only: ACKs travelling back are not delayed.
        """
        self._delays[(_node_id(source), _node_id(target))] = seconds

    def remove_delay(self, source: NodeRef, target: NodeRef) -> None:
        self._delays.pop((_node_id(source), _node_id(target)), None)

    async def replicate(self, source: str, target: str, message: Message) -> None:
        delay = self._delays.get((source, target), 0.0)
        if delay > 0:
            await asyncio.sleep(delay)
        await self._nodes[target].receive(message)
