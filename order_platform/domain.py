"""Domain services the saga coordinates: inventory and payments.

Both are idempotent by order id (reserving/charging twice for the same
order is a no-op returning the original result) -- the second line of
defence behind the consumer dedupe, and how real payment APIs behave
with idempotency keys. Failure injection flags drive saga tests.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field


class InsufficientStock(Exception):
    pass


class PaymentDeclined(Exception):
    pass


@dataclass
class Inventory:
    stock: dict[str, int] = field(default_factory=dict)
    _reservations: dict[str, dict[str, int]] = field(default_factory=dict)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def reserve(self, order_id: str, items: dict[str, int]) -> None:
        with self._lock:
            if order_id in self._reservations:
                return  # idempotent replay
            for sku, qty in items.items():
                if self.stock.get(sku, 0) < qty:
                    raise InsufficientStock(
                        f"{sku}: need {qty}, have {self.stock.get(sku, 0)}")
            for sku, qty in items.items():
                self.stock[sku] -= qty
            self._reservations[order_id] = dict(items)

    def release(self, order_id: str) -> bool:
        """Compensation for reserve(). Idempotent."""
        with self._lock:
            items = self._reservations.pop(order_id, None)
            if items is None:
                return False
            for sku, qty in items.items():
                self.stock[sku] = self.stock.get(sku, 0) + qty
            return True

    def is_reserved(self, order_id: str) -> bool:
        return order_id in self._reservations


@dataclass
class Payments:
    decline_orders: set[str] = field(default_factory=set)
    _charges: dict[str, int] = field(default_factory=dict)   # order_id -> cents
    _refunds: set[str] = field(default_factory=set)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def charge(self, order_id: str, amount_cents: int) -> None:
        with self._lock:
            if order_id in self._charges:
                return  # idempotency key = order_id; never double-charge
            if order_id in self.decline_orders:
                raise PaymentDeclined(f"card declined for {order_id}")
            self._charges[order_id] = amount_cents

    def refund(self, order_id: str) -> bool:
        """Compensation for charge(). Idempotent."""
        with self._lock:
            if order_id not in self._charges or order_id in self._refunds:
                return False
            self._refunds.add(order_id)
            return True

    def charged_cents(self, order_id: str) -> int:
        return self._charges.get(order_id, 0)

    def is_refunded(self, order_id: str) -> bool:
        return order_id in self._refunds
