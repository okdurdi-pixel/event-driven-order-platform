# Ledgerline architecture

## Components

| Component | File | Responsibility |
| --- | --- | --- |
| Platform | `order_platform/platform.py` | Wiring: store, relay, broker, saga consumer, projection consumer, metrics |
| Store (in-memory) | `order_platform/outbox.py` | Orders + outbox with a real transaction boundary (staged writes commit or roll back) |
| Store (SQLite) | `order_platform/sqlite_store.py` | Same contract, durable: orders, outbox, event store, processed-events, persisted DLQ |
| Outbox relay | `order_platform/outbox.py` | Publishes unpublished rows, then marks them; crash window modelled explicitly |
| Broker (simulated) | `order_platform/broker.py` | At-least-once delivery: duplicates, seeded shuffle, bounded redelivery, DLQ |
| Idempotent consumer | `order_platform/idempotency.py` | Dedupe by `event_id` + per-aggregate sequencing with buffering |
| Saga | `order_platform/saga.py` | Reserve → charge → ship; reverse-order idempotent compensation |
| Domain | `order_platform/domain.py` | Inventory/payments, idempotent by order id, failure injection |
| Metrics | `order_platform/metrics.py` | Lag snapshot (outbox depth, broker pending, consumer buffers) + Prometheus text |
| DLQ CLI | `order_platform/cli.py` | List/show/replay persisted dead letters; inspect event streams and outbox |

The broker is simulated in-process, deterministically, on purpose:
tests reproduce exactly what Kafka/SQS do to consumers (deliver twice,
deliver out of order, redeliver poison) without a cluster.

## Data flow

```mermaid
sequenceDiagram
    participant API as place_order
    participant DB as Store (orders+outbox)
    participant R as Relay
    participant B as Broker
    participant S as Saga consumer
    participant P as Projection consumer
    API->>DB: BEGIN; insert order; insert outbox(OrderPlaced); COMMIT
    R->>DB: read unpublished
    R->>B: publish OrderPlaced
    R->>DB: mark published
    B->>S: deliver (maybe twice, maybe shuffled)
    S->>S: dedupe + sequence check
    S->>B: publish InventoryReserved / PaymentCharged / OrderShipped
    B->>P: deliver each event
    P->>P: buffer until predecessors applied, then update read model
    Note over B,P: handler failure → redeliver (max 3) → DLQ → CLI replay
```

## Failure modes

| Failure | Behaviour |
| --- | --- |
| Crash between DB commit and publish | Impossible to lose the event: it is in the outbox, unpublished; next relay run sends it |
| Relay crashes after publish, before mark | Event published twice. Consumers dedupe by `event_id`; domain ops are idempotent by order id. Modelled by `crash_after_publish=True` |
| Duplicate delivery | Dropped by dedupe; counted in metrics (`duplicates_dropped`) |
| Out-of-order delivery | Early events buffer per aggregate and drain in sequence when the gap fills; buffer depth/age exposed as lag |
| Predecessor never arrives | Events stay buffered — visible, not silently applied. Production adds buffer-age alerting + timeout-to-DLQ (roadmap) |
| Payment declined / carrier rejects | Saga compensates completed steps in reverse order (refund, then release); each compensation idempotent |
| Consumer keeps failing (poison) | Bounded redelivery (3 attempts), then DLQ with last error; persisted when using `SqliteStore`; replay via CLI after fixing the consumer |
| Process restart (SQLite store) | Orders, unpublished outbox rows, event store, DLQ survive. In-memory saga/projection state does not — rebuild projection from the event store |

## Scaling path (honest swaps)

Nothing below is implemented; each replaces a named seam:

1. **Postgres for orders + outbox**, relay with
   `SELECT ... FOR UPDATE SKIP LOCKED`, or Debezium CDC tailing the
   WAL. The `transaction()` / `unpublished()` / `mark_published()`
   contract is already the SQL shape.
2. **Kafka or SQS as broker**, partition key = order id so
   per-aggregate ordering is mostly free and the consumer buffer only
   handles cross-partition/replay cases.
3. **`processed_events` in the handler's transaction** — the table
   exists in `SqliteStore`; production writes it atomically with each
   handler's state change instead of keeping an in-memory set.
4. **Schema registry / versioned contracts.** Every event already
   carries `version`; consumers must handle N and N-1 during deploys.
5. **Operational alerting**: DLQ depth/age, outbox depth, oldest
   buffered event age — all already in `platform.metrics()`; wire to
   Prometheus and alert thresholds.
6. **Reconciliation jobs** for money: compensation is best-effort;
   a periodic diff against the payment provider catches the rest.
