"""Test harness: an in-process Transport that can simulate network faults.

Lives in tests/ on purpose - production code never contains fault-injection logic.
Supports delays (iteration 1) and reordering (iteration 2); iteration 3 adds dropping.
"""
from __future__ import annotations

import asyncio
from typing import Dict, List, Tuple, Union

from replicated_log.core.models import Message
from replicated_log.core.secondary import SecondaryNode

NodeRef = Union[str, object]  # a node object with `.node_id`, or the id itself
Link = Tuple[str, str]  # (source id, target id), one direction


def _node_id(node: NodeRef) -> str:
    return getattr(node, "node_id", node)  # type: ignore[return-value]


def _link(source: NodeRef, target: NodeRef) -> Link:
    return _node_id(source), _node_id(target)


class MockedTransport:
    def __init__(self) -> None:
        self._nodes: Dict[str, SecondaryNode] = {}
        self._delays: Dict[Link, float] = {}
        self._reorder_counts: Dict[Link, int] = {}
        self._held: Dict[Link, List[Tuple[Message, "asyncio.Future[None]"]]] = {}

    def register(self, node: SecondaryNode) -> None:
        self._nodes[node.node_id] = node

    def set_delay(self, source: NodeRef, target: NodeRef, seconds: float) -> None:
        """Delay every message sent from `source` to `target` from now on.

        One direction only: ACKs travelling back are not delayed.
        """
        self._delays[_link(source, target)] = seconds

    def remove_delay(self, source: NodeRef, target: NodeRef) -> None:
        self._delays.pop(_link(source, target), None)

    def reorder_messages(self, source: NodeRef, target: NodeRef, messages_count: int = 2) -> None:
        """Hold the next `messages_count` messages on this link, then deliver them in
        reverse order. One-shot: later messages are delivered normally.

        A held message is not ACKed until the batch is delivered, so appends that wait
        for this secondary block until the batch is full - use w that doesn't need it.
        """
        link = _link(source, target)
        self._reorder_counts[link] = messages_count
        self._held[link] = []

    async def replicate(self, source: str, target: str, message: Message) -> None:
        link = (source, target)
        delay = self._delays.get(link, 0.0)
        if delay > 0:
            await asyncio.sleep(delay)
        if link in self._reorder_counts:
            await self._hold_and_reorder(link, message)
        else:
            await self._nodes[target].receive(message)

    async def _hold_and_reorder(self, link: Link, message: Message) -> None:
        delivered = asyncio.get_running_loop().create_future()
        held = self._held[link]
        held.append((message, delivered))
        if len(held) >= self._reorder_counts[link]:
            del self._reorder_counts[link]
            batch = list(reversed(self._held.pop(link)))
            for held_message, ack in batch:
                try:
                    await self._nodes[link[1]].receive(held_message)
                except Exception as error:
                    ack.set_exception(error)
                else:
                    ack.set_result(None)
        await delivered
