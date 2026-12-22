# Architecture decision records

## ADR-1: Transactional outbox over dual-write

**Decision.** `place_order` writes the order row and the
`OrderPlaced` outbox row in one transaction; a relay publishes.
**Why.** A DB commit and a broker publish cannot be atomic together.
Dual-writing loses events (crash after commit, before publish) or
invents them (publish, then rollback). The outbox makes the event part
of the transaction and moves publishing to a relay that can retry.
**Trade-off.** Publishing becomes at-least-once: the relay can crash
after publishing but before marking the row sent. Duplicates are
guaranteed eventually, so the rest of the system is built to absorb
them (ADR-2).

## ADR-2: At-least-once + idempotency, not exactly-once

**Decision.** Consumers dedupe by `event_id`; domain operations
(reserve, charge, refund, release) are idempotent by order id.
**Why.** Exactly-once end-to-end is a property you simulate, not one
brokers give you across crash windows. At-least-once plus idempotent
consumers produces the same observable outcome with honest mechanics —
and each layer is independently testable (duplicate delivery test
charges exactly once).
**Trade-off.** Every handler must be written idempotently, forever.
That discipline is the price; the alternative is pretending.

## ADR-3: Mark processed after handling, never before

**Decision.** The idempotent consumer runs the handler first, then
records the event id. A handler exception leaves the event unmarked,
so the broker redelivers or dead-letters it.
**Why.** Marking first turns a transient failure into silent data
loss — the worst failure mode in an order system. Redelivery is
visible and recoverable.
**Trade-off.** A handler that succeeds but whose mark is lost runs
twice; ADR-2's idempotency is what makes that safe.

## ADR-4: Per-aggregate sequencing, not global ordering

**Decision.** Sequence numbers are per order; early events buffer and
drain in order; unrelated orders never block each other.
**Why.** Ordering only matters within one aggregate
(`PaymentCharged` before `InventoryReserved` corrupts that order's
projection; order A's events vs order B's do not interact). Global
ordering would serialise the whole platform for no correctness gain.
**Trade-off.** A permanently missing predecessor leaves events
buffered indefinitely. Buffer depth and oldest-buffered age are
exported as lag metrics so this is an alert, not a mystery; a
timeout-to-DLQ policy is on the roadmap.

## ADR-5: Orchestrated saga with reverse-order compensation

**Decision.** One orchestrator owns reserve → charge → ship and the
compensation stack; compensations run in reverse completion order
(refund before release) and are idempotent.
**Why.** "Why is this order stuck?" has one place to look, and the
event log is a complete audit trail with gapless per-order sequences.
Choreography decouples services further but spreads the flow across
handlers.
**Trade-off.** The orchestrator is a coupling point and must itself be
made durable in production (its state here is in-memory; the event
store is the recovery source). Money movement still needs
reconciliation against the payment provider — compensation is not a
substitute.
