"""Order saga: reserve inventory -> charge payment -> ship.

No distributed transaction spans inventory, payments and shipping, so
each step has a compensating action (release / refund). On failure the
saga compensates completed steps in reverse order and records every
transition as an event with a gapless per-order sequence -- the event
log is the audit trail. Compensations are idempotent, so re-running a
compensation (duplicate delivery, retry) is safe.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from . import events as ev
from .domain import InsufficientStock, Inventory, PaymentDeclined, Payments
from .events import Event


class OrderStatus(Enum):
    PLACED = "placed"
    RESERVED = "reserved"
    PAID = "paid"
    SHIPPED = "shipped"
    CANCELLED = "cancelled"


@dataclass
class SagaResult:
    order_id: str
    status: OrderStatus
    events: list[Event] = field(default_factory=list)
    failure_reason: str | None = None
    compensated: list[str] = field(default_factory=list)


class OrderSaga:
    def __init__(self, inventory: Inventory, payments: Payments,
                 fail_shipping_for: set[str] | None = None):
        self.inventory = inventory
        self.payments = payments
        self.fail_shipping_for = fail_shipping_for or set()

    def execute(self, order_id: str, items: dict[str, int],
                amount_cents: int) -> SagaResult:
        result = SagaResult(order_id=order_id, status=OrderStatus.PLACED)
        seq = 0

        def emit(type_: str, **payload) -> None:
            nonlocal seq
            seq += 1
            result.events.append(Event(type=type_, aggregate_id=order_id,
                                       sequence=seq, payload=payload))

        emit(ev.ORDER_PLACED, items=items, amount_cents=amount_cents)
        completed: list[str] = []
        try:
            # Step 1: reserve inventory
            try:
                self.inventory.reserve(order_id, items)
            except InsufficientStock as exc:
                emit(ev.INVENTORY_RESERVATION_FAILED, reason=str(exc))
                raise _SagaFailed(str(exc)) from exc
            completed.append("reserve")
            result.status = OrderStatus.RESERVED
            emit(ev.INVENTORY_RESERVED, items=items)

            # Step 2: charge payment
            try:
                self.payments.charge(order_id, amount_cents)
            except PaymentDeclined as exc:
                emit(ev.PAYMENT_FAILED, reason=str(exc))
                raise _SagaFailed(str(exc)) from exc
            completed.append("charge")
            result.status = OrderStatus.PAID
            emit(ev.PAYMENT_CHARGED, amount_cents=amount_cents)

            # Step 3: ship
            if order_id in self.fail_shipping_for:
                raise _SagaFailed("carrier rejected shipment")
            result.status = OrderStatus.SHIPPED
            emit(ev.ORDER_SHIPPED)
            return result

        except _SagaFailed as failure:
            result.failure_reason = str(failure)
            # Compensate in reverse order of completion.
            for step in reversed(completed):
                if step == "charge" and self.payments.refund(order_id):
                    result.compensated.append("refund")
                    emit(ev.PAYMENT_REFUNDED, amount_cents=amount_cents)
                if step == "reserve" and self.inventory.release(order_id):
                    result.compensated.append("release_inventory")
                    emit(ev.INVENTORY_RELEASED, items=items)
            result.status = OrderStatus.CANCELLED
            emit(ev.ORDER_CANCELLED, reason=result.failure_reason)
            return result


class _SagaFailed(Exception):
    pass
