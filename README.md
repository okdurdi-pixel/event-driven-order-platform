# Ledgerline

An event-driven order platform built around the failure modes that actually break order systems: dual writes, duplicate delivery, out-of-order events, and partial failure across services.

[![CI](https://github.com/okdurdi-pixel/event-driven-order-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/okdurdi-pixel/event-driven-order-platform/actions/workflows/ci.yml)
[![Tests](https://img.shields.io/badge/tests-30%20passing-informational.svg)](tests/)
[![License: MIT](https://img.shields.io/badge/license-MIT-informational.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-informational.svg)](pyproject.toml)

**Interactive demo:** open [`web/index.html`](web/index.html) in a browser (or `make web`). Step through the order saga with injected failures — declined payment, carrier rejection, duplicate and out-of-order delivery — and watch compensation run in reverse while the projection stays correct. Includes a dead-letter queue with replay and a lag panel.

The Python core is standard-library only. The broker is simulated in-process, deterministically, so tests reproduce exactly what a real broker (Kafka, SQS) does to consumers: deliver twice, deliver out of order, and redeliver poison messages. An optional SQLite store makes orders, outbox, event store, and dead letters durable across restarts.

## Why this exists

Order systems rarely break on the happy path. They break when the database commits but the event never publishes, when the broker delivers `PaymentCharged` twice and the customer is charged twice, when events arrive out of order and the read model corrupts, or when shipping fails after payment and nobody refunds. Each of those has a named pattern — transactional outbox, idempotent consumers, per-aggregate sequencing, saga compensation, dead-letter queue — and Ledgerline implements all of them against a broker that deliberately misbehaves, so the patterns are proven by tests rather than asserted in prose.

## Features

| Capability | Implementation |
| --- | --- |
| Transactional outbox | Order row + `OrderPlaced` event commit atomically; relay publishes unpublished rows; relay-crash window modelled explicitly |
| Idempotent consumers | Dedupe by `event_id`; handler runs before marking processed, so transient failures redeliver instead of being lost |
| Ordering | Per-aggregate sequence numbers; early events buffer and drain in order when the gap fills |
| Saga | Reserve inventory → charge payment → ship, reverse-order compensation (refund, then release); compensations idempotent |
| Dead-letter queue | Bounded redelivery (3 attempts), then DLQ with last error; persisted with the SQLite store; replay via CLI |
| Durable store | Optional `SqliteStore`: orders, outbox, event store, processed-events, dead letters — survives restart |
| Lag metrics | Outbox depth, broker pending, per-consumer buffer depth/age, duplicates dropped; Prometheus text |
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
    DLQ -. "CLI replay" .-> Outbox
```

```mermaid
sequenceDiagram
    participant API as place_order
    participant DB as Store
    participant R as Relay
    participant B as Broker
    participant S as Saga
    participant P as Projection
    API->>DB: BEGIN; insert order + outbox event; COMMIT
    R->>B: publish OrderPlaced, then mark published
    B->>S: deliver (duplicates possible)
    S->>B: InventoryReserved, PaymentCharged, OrderShipped
    B->>P: deliver each event (order enforced per order)
    Note over S,P: on failure: compensate in reverse, emit events
```

Component detail, failure modes, and the scaling path: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). Decisions: [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Quickstart

```bash
git clone https://github.com/okdurdi-pixel/event-driven-order-platform
cd event-driven-order-platform
python3 demo.py                              # no installs, no services
python3 -m unittest discover -s tests -v     # 30 tests
make web                                     # demo UI on :8080
```

As a library, with durability switched on:

```python
from order_platform import Inventory, OrderPlatform, Payments, SqliteStore

platform = OrderPlatform(
    inventory=Inventory(stock={"sku-book": 3}),
    payments=Payments(decline_orders={"order-2"}),
    store=SqliteStore("orders.db"))          # durable outbox + DLQ
platform.place_order("order-1", {"sku-book": 1}, amount_cents=4999)
platform.place_order("order-2", {"sku-book": 1}, amount_cents=4999)
platform.run()  # relay -> broker -> saga + projection
print(platform.projection["order-1"]["status"])  # shipped
print(platform.projection["order-2"]["status"])  # cancelled, stock released
print(platform.metrics().to_prometheus())        # lag snapshot
```

Operator CLI for the persisted dead-letter queue and event store:

```bash
python3 -m order_platform.cli --db orders.db dlq list
python3 -m order_platform.cli --db orders.db dlq show 3
python3 -m order_platform.cli --db orders.db dlq replay 3   # or --all
python3 -m order_platform.cli --db orders.db events order-1
python3 -m order_platform.cli --db orders.db outbox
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

## API reference

| Entry point | Purpose |
| --- | --- |
| `OrderPlatform(inventory, payments, broker, fail_shipping_for, store)` | Wired platform; `store=SqliteStore(path)` for durability |
| `platform.place_order(order_id, items, amount_cents)` | Atomic order + outbox write; returns the `OrderPlaced` event |
| `platform.run()` | Relay → broker → consumers until quiescent |
| `platform.projection[order_id]` | Read model: `status` + event `history` |
| `platform.metrics()` | `PipelineMetrics`: outbox depth, broker pending, DLQ depth, per-consumer lag; `.to_prometheus()` |
| `Broker(max_attempts, duplicate_factor, shuffle_seed)` | Failure-injecting broker; `replay_dead_letters()` |
| `SqliteStore.events_for(order_id)` | Ordered event stream (audit / projection rebuild) |
| `python3 -m order_platform.cli --db …` | DLQ list/show/replay, event stream, outbox inspection |

Events are frozen dataclasses (`type`, `aggregate_id`, `sequence`, `payload`, `event_id`, `occurred_at`, `version`) serialising to JSON exactly as they would on Kafka/SQS.

## Design decisions and trade-offs

| Decision | Why | Cost |
| --- | --- | --- |
| Outbox over dual-write | DB commit + broker publish cannot be atomic; the outbox makes the event part of the transaction | Publishing is at-least-once; duplicates guaranteed eventually |
| At-least-once + idempotency | Exactly-once end-to-end is simulated, not given; idempotent consumers match the observable outcome | Every handler must be idempotent, forever |
| Mark processed after handling | Marking first turns transient failure into silent data loss | A lost mark re-runs the handler; idempotency makes that safe |
| Per-aggregate sequencing | Ordering matters within one order, not across orders | Missing predecessor buffers visibly; needs age alerting |
| Orchestrated saga, reverse compensation | One place owns flow, compensation order, and audit log | Orchestrator is a coupling point; must be durable in production |
| Simulated broker | Deterministic reproduction of duplicates/shuffle/poison in tests | No network, partitions, or consumer-group behaviour |

Full ADRs: [`docs/DECISIONS.md`](docs/DECISIONS.md).

## How this maps to production

Honest swaps — none of these are in the code; each replaces a named seam:

- Postgres for orders + outbox (relay with `SELECT ... FOR UPDATE SKIP LOCKED`, or Debezium CDC), Kafka or SQS as broker, partition key = order id.
- `processed_events(event_id PRIMARY KEY)` written in the same transaction as each handler's state change (the table exists in `SqliteStore`).
- Schema registry / versioned event contracts; the `version` field on every event is the seam.
- DLQ alerting on depth and age plus a replay runbook (the CLI is the local version); buffer-age alerts for stuck sequences.
- Payment-provider idempotency keys (the order id already plays that role) and reconciliation jobs for what compensation cannot fix.

## Performance

Local, synthetic, in-process broker, shared-CPU VM, Python 3.12 — reproduce with `python3 scripts/benchmark.py`; detail in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

| Configuration (1,000 orders, 4 events each) | Result |
| --- | --- |
| In-memory store, clean delivery | 0.33 ms/order (~3,000 orders/s) |
| Duplicate delivery (everything twice) | 0.33 ms/order — dedupe is a set lookup |
| Shuffled delivery | 0.32 ms/order |
| SQLite store (WAL) | 1.30 ms/order (~770 orders/s) — durability costs ~4x |

These compare this code's own configurations; they are not Kafka/Postgres numbers. A real deployment is bounded by the database, broker, and payment provider.

## Security considerations

- Event payloads are plain JSON dicts; treat them as untrusted at consumer boundaries in production (schema validation, size limits) — here they are produced only by the platform itself.
- The DLQ CLI operates on a local SQLite file: whoever can write the file can replay events. Replay preserves the original event id, so idempotent consumers absorb replays safely, but file access is still an operator privilege.
- Payment amounts are integer cents throughout; no floats near money. Charges are idempotent by order id, mirroring payment-provider idempotency keys.
- No secrets, network calls, or external services in the core; failure injection flags are constructor arguments, not environment backdoors.

## Roadmap

- Buffer timeout-to-DLQ policy for permanently missing predecessors.
- Projection rebuild command from the event store.
- Saga state persistence (resume mid-saga after restart).
- Event schema versioning examples (v1 → v2 consumer compatibility).
- Backpressure: bounded broker queue with publish rejection policy.

## Interview talking points

**What problem does the transactional outbox solve?**
The dual-write problem: a DB commit and a broker publish cannot be atomic together. The outbox makes the event part of the DB transaction and moves publishing to a relay, accepting duplicates in exchange for never losing an event.

**Why not exactly-once delivery?**
Because crash windows make it a property you simulate, not one brokers give end-to-end. At-least-once plus idempotent consumers achieves the same observable outcome with honest mechanics.

**Duplicate vs out-of-order: same fix?**
No. Dedupe by event id handles duplicates; it does nothing for `PaymentCharged` arriving before `InventoryReserved`. That needs per-aggregate sequencing with buffering — and a policy for a predecessor that never arrives.

**Orchestration or choreography for the saga?**
This uses an orchestrator: one place owns flow, compensation order, and audit log, which is easier to reason about and test. Choreography decouples further but spreads the flow across handlers, making "why is this order stuck?" harder.

**What happens when compensation itself fails?**
Compensations are idempotent and retried; if one still fails, the order sits in a visible non-terminal state for reconciliation rather than silently diverging. Money movement needs a reconciliation job against the payment provider, not just retries.

**How do you know the pipeline is healthy?**
Lag, in three places: outbox depth (relay behind), broker pending (delivery behind), and consumer buffer depth/age (stuck sequence). All three are in `platform.metrics()` with Prometheus exposition; DLQ depth is the fourth number.

## Repository layout

```text
order_platform/  events, broker, outbox, sqlite_store, idempotency,
                 domain, saga, platform, metrics, cli
tests/           30 unittest tests (outbox atomicity, dedupe, ordering,
                 DLQ, saga, SQLite durability, lag metrics, CLI)
docs/            ARCHITECTURE.md, DECISIONS.md, BENCHMARKS.md
scripts/         benchmark.py (local, synthetic)
web/             self-contained interactive demo (no build step)
demo.py          CLI walkthrough of the four failure modes
```

## License

MIT — see [LICENSE](LICENSE). Built by [Om Durdi](https://github.com/okdurdi-pixel).
