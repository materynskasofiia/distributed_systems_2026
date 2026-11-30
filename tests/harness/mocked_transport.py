"""Test harness: an in-process Transport that can simulate network faults.

Lives in tests/ on purpose - production code never contains fault-injection logic.
Supports delays (iteration 1), reordering (iteration 2) and dropping (iteration 3),
for replication and heartbeats.

Like a real network, a message that is already on its way keeps going even if the
sender gives up waiting for it (times out): a delayed message still arrives later,
which is what makes retries produce duplicates.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from typing import Dict, List, Set, Tuple, Union

from replicated_log.core.models import Ack, Message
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
        self._dropped: Set[Link] = set()
        self._reorder_counts: Dict[Link, int] = {}
        self._held: Dict[Link, List[Tuple[Message, "asyncio.Future[Ack]"]]] = {}
        self._in_transit: Set["asyncio.Task[Ack]"] = set()
        self.sent: Counter = Counter()  # attempts per (source, target, message text)

    def register(self, node: SecondaryNode) -> None:
        """Add a node, or replace it - registering a fresh node under the same id
        simulates a restart that lost all in-memory state."""
        self._nodes[node.node_id] = node

    def set_delay(self, source: NodeRef, target: NodeRef, seconds: float) -> None:
        """Delay every message sent from `source` to `target` from now on.

        One direction only: ACKs travelling back are not delayed.
        """
        self._delays[_link(source, target)] = seconds

    def remove_delay(self, source: NodeRef, target: NodeRef) -> None:
        self._delays.pop(_link(source, target), None)

    def drop_message(self, source: NodeRef, target: NodeRef) -> None:
        """Lose every message sent from `source` to `target` from now on.

        A lost message never arrives and is never ACKed: the sender only notices
        through its own timeout, as with a real network or a paused node.
        """
        self._dropped.add(_link(source, target))

    def remove_drop(self, source: NodeRef, target: NodeRef) -> None:
        self._dropped.discard(_link(source, target))

    def reorder_messages(self, source: NodeRef, target: NodeRef, messages_count: int = 2) -> None:
        """Hold the next `messages_count` messages on this link, then deliver them in
        reverse order. One-shot: later messages are delivered normally.

        A held message is not ACKed until the batch is delivered, so appends that wait
        for this secondary block until the batch is full - use w that doesn't need it.
        """
        link = _link(source, target)
        self._reorder_counts[link] = messages_count
        self._held[link] = []

    async def replicate(self, source: str, target: str, message: Message) -> Ack:
        link = (source, target)
        self.sent[(source, target, message.text)] += 1
        if link in self._dropped:
            await asyncio.Event().wait()  # lost: no delivery, no ACK, ever
        # Delivery runs on its own; shield() lets the sender stop waiting (timeout)
        # without recalling a message that is already on the wire.
        delivery = asyncio.ensure_future(self._deliver(link, message))
        self._in_transit.add(delivery)
        delivery.add_done_callback(self._in_transit.discard)
        return await asyncio.shield(delivery)

    async def heartbeat(self, source: str, target: str) -> str:
        """A dropped link loses heartbeats too; a delay doesn't apply to them (the node
        is slow at replicating, not dead), like the real secondary's /health."""
        if (source, target) in self._dropped:
            await asyncio.Event().wait()
        return self._nodes[target].boot_id

    async def _deliver(self, link: Link, message: Message) -> Ack:
        delay = self._delays.get(link, 0.0)
        if delay > 0:
            await asyncio.sleep(delay)
        if link in self._reorder_counts:
            return await self._hold_and_reorder(link, message)
        return await self._nodes[link[1]].receive(message)

    async def _hold_and_reorder(self, link: Link, message: Message) -> Ack:
        delivered = asyncio.get_running_loop().create_future()
        held = self._held[link]
        held.append((message, delivered))
        if len(held) >= self._reorder_counts[link]:
            del self._reorder_counts[link]
            batch = list(reversed(self._held.pop(link)))
            for held_message, ack in batch:
                try:
                    ack.set_result(await self._nodes[link[1]].receive(held_message))
                except Exception as error:
                    ack.set_exception(error)
        return await delivered
