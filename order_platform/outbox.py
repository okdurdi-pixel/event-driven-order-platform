"""Transactional outbox.

The dual-write problem: writing an order to the DB and publishing an
event to a broker are two systems -- a crash between them loses or
duplicates the event. The outbox pattern writes the event into an
outbox table *in the same transaction* as the state change; a relay
then publishes unpublished rows and marks them sent. Publishing is
at-least-once (relay may crash after publish, before mark), which is
why consumers must be idempotent.

Here the "database" is an in-memory store with a real transaction
boundary: staged writes commit atomically under a lock, or roll back
entirely on exception. The interface mirrors what the SQL version does
(``BEGIN; INSERT order; INSERT outbox; COMMIT``).
"""
from __future__ import annotations

import threading
from contextlib import contextmanager
from dataclasses import dataclass, field

from .broker import Broker
from .events import Event


@dataclass
class OutboxRow:
    topic: str
    event: Event
    published: bool = False
    publish_attempts: int = 0


class Store:
    """In-memory DB stand-in: orders + outbox, atomic transactions."""

    def __init__(self) -> None:
        self.orders: dict[str, dict] = {}
        self.outbox: list[OutboxRow] = []
        self._lock = threading.RLock()

    @contextmanager
    def transaction(self):
        """Stage order + outbox writes; commit both or neither."""
        with self._lock:
            staged_orders: dict[str, dict] = {}
            staged_outbox: list[OutboxRow] = []
            tx = _Transaction(staged_orders, staged_outbox)
            try:
                yield tx
            except BaseException:
                raise  # rollback: staged writes are simply discarded
            self.orders.update(staged_orders)
            self.outbox.extend(staged_outbox)

    def unpublished(self) -> list[OutboxRow]:
        with self._lock:
            return [r for r in self.outbox if not r.published]

    def outbox_depth(self) -> int:
        return len(self.unpublished())


class _Transaction:
    def __init__(self, orders: dict, outbox: list):
        self._orders = orders
        self._outbox = outbox

    def put_order(self, order_id: str, record: dict) -> None:
        self._orders[order_id] = record

    def emit(self, topic: str, event: Event) -> None:
        self._outbox.append(OutboxRow(topic=topic, event=event))


class OutboxRelay:
    """Publishes unpublished outbox rows, then marks them published.

    ``crash_after_publish`` simulates the classic relay crash window:
    the event reaches the broker but the row stays unpublished, so the
    next relay run publishes it again -- a duplicate consumers must
    absorb via idempotency.
    """

    def __init__(self, store: Store, broker: Broker):
        self.store = store
        self.broker = broker

    def run_once(self, *, crash_after_publish: bool = False) -> int:
        published = 0
        for row in self.store.unpublished():
            row.publish_attempts += 1
            self.broker.publish(row.topic, row.event)
            published += 1
            if crash_after_publish:
                raise RuntimeError("simulated relay crash after publish")
            mark = getattr(self.store, "mark_published", None)
            if mark is not None:
                mark(row)
            else:
                row.published = True
        return published
