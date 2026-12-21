"""Domain events. Every event carries an id (dedupe), aggregate id +
per-aggregate sequence (ordering), and a type. Payloads are plain dicts
so events serialise to JSON exactly as they would on Kafka/SQS."""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Event:
    type: str
    aggregate_id: str
    sequence: int                 # per-aggregate, starts at 1, gapless at source
    payload: dict = field(default_factory=dict)
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    occurred_at: float = field(default_factory=time.time)
    version: int = 1

    def to_json(self) -> str:
        return json.dumps({
            "event_id": self.event_id, "type": self.type,
            "aggregate_id": self.aggregate_id, "sequence": self.sequence,
            "payload": self.payload, "occurred_at": self.occurred_at,
            "version": self.version}, sort_keys=True)

    @classmethod
    def from_json(cls, raw: str) -> "Event":
        d = json.loads(raw)
        return cls(type=d["type"], aggregate_id=d["aggregate_id"],
                   sequence=d["sequence"], payload=d["payload"],
                   event_id=d["event_id"], occurred_at=d["occurred_at"],
                   version=d.get("version", 1))


# Event type names (past tense: facts, not commands)
ORDER_PLACED = "OrderPlaced"
INVENTORY_RESERVED = "InventoryReserved"
INVENTORY_RESERVATION_FAILED = "InventoryReservationFailed"
PAYMENT_CHARGED = "PaymentCharged"
PAYMENT_FAILED = "PaymentFailed"
ORDER_SHIPPED = "OrderShipped"
ORDER_CANCELLED = "OrderCancelled"
INVENTORY_RELEASED = "InventoryReleased"
PAYMENT_REFUNDED = "PaymentRefunded"
