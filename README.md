# Ledgerline

An event-driven order platform built around the failure modes that actually break order systems: dual writes, duplicate delivery, out-of-order events, and partial failure across services.

[![CI](https://github.com/okdurdi-pixel/event-driven-order-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/okdurdi-pixel/event-driven-order-platform/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-informational.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-informational.svg)](pyproject.toml)

**Interactive demo:** open [`web/index.html`](web/index.html) in a browser (or `make web`). Place orders with injected failures — declined payment, carrier rejection, duplicate and out-of-order delivery — and watch the saga compensate and the projection stay correct. There is a dead-letter queue with replay.

The Python core is standard-library only. The broker is simulated in-process, deterministically, so tests can reproduce exactly what a real broker (Kafka, SQS) would do to your consumers: deliver twice, deliver out of order, and redeliver poison messages.

## What it does

| Capability | Implementation |
| --- | --- |
| Transactional outbox | Order row + `OrderPlaced` event commit atomically; a relay publishes unpublished rows. Relay-crash window modelled explicitly |
| Idempotent consumers | Dedupe by `event_id`; handler runs before marking processed, so transient failures redeliver instead of being lost |
| Ordering | Per-aggregate sequence numbers; early events buffer and drain in order when the gap fills |
| Saga | Reserve inventory → charge payment → ship, with reverse-order compensation (refund, then release). Compensations are idempotent |
| Dead-letter queue | Bounded redelivery (3 attempts), then DLQ with the last error; replay after fixing the consumer |
| Read model | Projection consumer builds order status/history from the event stream (CQRS-lite) |
| Simulated broker | `duplicate_factor` and seeded `shuffle` reproduce at-least-once and out-of-order delivery in tests |

## Architecture

```mermaid
flowchart LR
    API["place_order"] --> TX{"One transaction"}
    TX --> Orders[("orders")]
    TX --> Outbox[("outbox")]
    Outbox --> Relay["Outbox relay"] --> Broker["Broker<br/>at-least-once"]
    Broker --> SagaC["Idempotent consumer"] --> Saga["Order saga"]
    Saga --> Inv["Inventory"]
    Saga --> Pay["Payments"]
    Saga --> Ship["Shipping"]
    Saga -. "events + compensations" .-> Broker
    Broker --> Proj["Projection consumer"] --> View[("order read model")]
    Broker -. "3 failed attempts" .-> DLQ["Dead-letter queue"]
```

## Quickstart

```bash
git clone https://github.com/okdurdi-pixel/event-driven-order-platform
cd event-driven-order-platform
python3 demo.py                              # no installs, no services
python3 -m unittest discover -s tests -v     # 22 tests
make web                                     # demo UI on :8080
```

Use it as a library:

```python
from order_platform import OrderPlatform, Inventory, Payments

platform = OrderPlatform(
    inventory=Inventory(stock={"sku-book": 3}),
    payments=Payments(decline_orders={"order-2"}))
platform.place_order("order-1", {"sku-book": 1}, amount_cents=4999)
platform.place_order("order-2", {"sku-book": 1}, amount_cents=4999)
platform.run()  # relay -> broker -> saga + projection
print(platform.projection["order-1"]["status"])  # shipped
print(platform.projection["order-2"]["status"])  # cancelled, stock released
```

## Example run

Actual output from `python3 demo.py` (abridged):

```text
1) Happy path + payment decline (saga compensation)
  order-1: status=shipped compensated=[] reason=None
    events: ['OrderPlaced', 'InventoryReserved', 'PaymentCharged', 'OrderShipped']
  order-2: status=cancelled compensated=['release_inventory'] reason=card declined for order-2
    events: ['OrderPlaced', 'InventoryReserved', 'PaymentFailed', 'InventoryReleased', 'OrderCancelled']

2) Duplicate delivery (broker delivers everything twice)
  charged once: 4999 cents; projection dupes dropped: 4

3) Out-of-order delivery (shuffled, seeded)
  buffered-then-applied: 1, still buffered: 0

4) Poison message -> dead-letter queue, then replay
  dead letters: [('order-5', 3, 'RuntimeError: downstream unavailable')]
  replaying 1 dead letter(s)...
  replay succeeded for OrderPlaced
```

## Design decisions

- **Outbox over dual-write.** Writing the order and publishing the event are two systems; a crash between them loses or invents events. Writing the event into an outbox table in the same transaction makes them atomic, and the relay turns that into at-least-once publishing.
- **At-least-once + idempotency, not exactly-once.** The relay can crash after publishing but before marking the row sent, so duplicates are guaranteed eventually. The system is designed to absorb them (consumer dedupe, idempotent domain operations) rather than pretend they won't happen.
- **Mark processed after handling.** If the consumer recorded the event id before running the handler, a transient failure would become silent data loss. Handler first, then mark; failures redeliver or dead-letter.
- **Sequence per aggregate, not globally.** Ordering only matters within one order. Per-aggregate sequences let unrelated orders proceed independently while one order's events apply in order; a missing predecessor buffers visibly instead of corrupting state.
- **Compensation in reverse order, and idempotent.** Refund before releasing inventory mirrors undoing a stack. Each compensation is safe to run twice, because in an event-driven system it eventually will be.
- **DLQ as an operational tool.** Poison messages stop blocking the topic after bounded attempts, keep their last error, and can be replayed after a fix — the difference between an incident and a stuck queue.

Trade-offs: the store and broker are in-memory simulations with real transaction/delivery semantics but no durability; saga orchestration is centralised (an orchestrator) rather than choreographed via events between services; buffered out-of-order events have no timeout-to-DLQ policy yet.

## What production would add

- Postgres for orders + outbox (with `SELECT ... FOR UPDATE SKIP LOCKED` in the relay, or Debezium CDC), Kafka or SQS as the broker, partition key = order id for per-aggregate ordering.
- `processed_events(event_id PRIMARY KEY)` written in the same transaction as each handler's state change.
- Schema registry / versioned event contracts; the `version` field on every event is the seam.
- DLQ alerting on depth and age, plus a replay runbook; buffer-age alerts for stuck sequences.
- Payment provider idempotency keys (the order id already plays that role here) and reconciliation jobs for the cases compensation can't fix.

## Interview talking points

**What problem does the transactional outbox solve?**
The dual-write problem: a DB commit and a broker publish can't be atomic together. The outbox makes the event part of the DB transaction and moves publishing to a relay, accepting duplicates in exchange for never losing an event.

**Why not exactly-once delivery?**
Because the crash windows make it a property you simulate, not one brokers give you end-to-end. At-least-once plus idempotent consumers achieves the same observable outcome with honest mechanics.

**Duplicate vs out-of-order: same fix?**
No. Dedupe by event id handles duplicates; it does nothing for `PaymentCharged` arriving before `InventoryReserved`. That needs per-aggregate sequencing with buffering — and a policy for a predecessor that never arrives.

**Orchestration or choreography for the saga?**
This uses an orchestrator: one place owns the flow, compensation order and audit log, which is easier to reason about and test. Choreography decouples services further but spreads the flow across handlers, making "why is this order stuck?" harder to answer.

**What happens when compensation itself fails?**
Compensations are idempotent and retried; if one still fails, the order sits in a visible non-terminal state for reconciliation rather than silently diverging. Money movement in particular needs a reconciliation job against the payment provider, not just retries.

## Repository layout

```text
order_platform/  events, broker, outbox, idempotency, domain, saga, platform
tests/           22 unittest tests (outbox atomicity, dedupe, ordering, DLQ, saga)
web/             self-contained interactive demo (no build step)
demo.py          CLI walkthrough of the four failure modes
```

## License

MIT — see [LICENSE](LICENSE). Built by [Om Durdi](https://github.com/okdurdi-pixel).
