"""Wires store + outbox relay + broker + saga + idempotent consumers.

Flow: ``place_order`` writes the order and its OrderPlaced event in one
transaction (outbox). The relay publishes to the broker. The saga
consumer (idempotent + order-aware) executes reserve/charge/ship and
publishes the resulting events. A projection consumer maintains a
read model (order status view) from the event stream -- the CQRS-lite
half of the design.
"""
from __future__ import annotations

from . import events as ev
from .broker import Broker
from .domain import Inventory, Payments
from .events import Event
from .idempotency import IdempotentConsumer
from .metrics import PipelineMetrics, consumer_lag
from .outbox import OutboxRelay, Store
from .saga import OrderSaga, SagaResult

TOPIC = "orders"


class OrderPlatform:
    def __init__(self, inventory: Inventory | None = None,
                 payments: Payments | None = None, broker: Broker | None = None,
                 fail_shipping_for: set[str] | None = None,
                 store=None):
        # store: in-memory Store by default; pass SqliteStore(path) for
        # durability (orders + outbox + event store + persisted DLQ).
        self.store = store or Store()
        self.broker = broker or Broker()
        self.relay = OutboxRelay(self.store, self.broker)
        self.inventory = inventory or Inventory(stock={"sku-book": 10, "sku-mug": 5})
        self.payments = payments or Payments()
        self.saga = OrderSaga(self.inventory, self.payments, fail_shipping_for)
        self.saga_results: dict[str, SagaResult] = {}
        self.projection: dict[str, dict] = {}

        self.saga_consumer = IdempotentConsumer("order-saga", self._on_order_placed)
        self.projection_consumer = IdempotentConsumer(
            "order-projection", self._on_event, enforce_order=True)
        record_dlq = getattr(self.store, "record_dead_letter", None)
        if record_dlq is not None and self.broker.on_dead_letter is None:
            self.broker.on_dead_letter = record_dlq
        self.broker.subscribe(TOPIC, "order-saga", self._route_saga)
        self.broker.subscribe(TOPIC, "order-projection", self.projection_consumer)

    # -- write side -----------------------------------------------------
    def place_order(self, order_id: str, items: dict[str, int],
                    amount_cents: int) -> Event:
        """Atomic: order row + OrderPlaced outbox row, or neither."""
        event = Event(type=ev.ORDER_PLACED, aggregate_id=order_id, sequence=1,
                      payload={"items": items, "amount_cents": amount_cents})
        with self.store.transaction() as tx:
            tx.put_order(order_id, {"order_id": order_id, "items": items,
                                    "amount_cents": amount_cents,
                                    "status": "placed"})
            tx.emit(TOPIC, event)
        return event

    def run(self) -> None:
        """Relay outbox -> broker -> consumers, until quiescent."""
        for _ in range(10):
            published = self.relay.run_once()
            self.broker.drain()
            if published == 0 and self.broker.pending() == 0:
                break

    def metrics(self) -> PipelineMetrics:
        """Lag snapshot: outbox depth, broker pending, consumer buffers."""
        dlq_depth = (len(self.store.dead_letters())
                     if hasattr(self.store, "dead_letters")
                     else len(self.broker.dead_letters))
        return PipelineMetrics(
            outbox_depth=self.store.outbox_depth(),
            broker_pending=self.broker.pending(),
            published=self.broker.stats.published,
            delivered=self.broker.stats.delivered,
            redelivered=self.broker.stats.redelivered,
            dead_lettered=self.broker.stats.dead_lettered,
            dlq_depth=dlq_depth,
            consumers=(consumer_lag(self.saga_consumer),
                       consumer_lag(self.projection_consumer)))

    # -- consumers ------------------------------------------------------
    def _route_saga(self, event: Event) -> None:
        # The saga reacts only to OrderPlaced; later events are its own
        # output. Sequence enforcement for the saga is trivially seq=1.
        if event.type == ev.ORDER_PLACED:
            self.saga_consumer(event)

    def _on_order_placed(self, event: Event) -> None:
        result = self.saga.execute(event.aggregate_id,
                                   event.payload["items"],
                                   event.payload["amount_cents"])
        self.saga_results[event.aggregate_id] = result
        # Publish saga events (skip OrderPlaced: already on the topic).
        # In production these go through the saga service's own outbox.
        for saga_event in result.events[1:]:
            self.broker.publish(TOPIC, saga_event)

    _STATUS_BY_EVENT = {
        ev.ORDER_PLACED: "placed", ev.INVENTORY_RESERVED: "reserved",
        ev.PAYMENT_CHARGED: "paid", ev.ORDER_SHIPPED: "shipped",
        ev.ORDER_CANCELLED: "cancelled",
    }

    def _on_event(self, event: Event) -> None:
        view = self.projection.setdefault(
            event.aggregate_id,
            {"order_id": event.aggregate_id, "status": "unknown", "history": []})
        view["history"].append(event.type)
        if event.type in self._STATUS_BY_EVENT:
            view["status"] = self._STATUS_BY_EVENT[event.type]
