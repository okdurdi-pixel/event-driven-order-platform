# Changelog

All notable changes to this project are documented here. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/).

## [1.1.0] - 2026-12-21

### Added
- Durable SQLite store (`SqliteStore`): orders, transactional outbox,
  event store, processed-events dedupe table, and persisted dead
  letters — same `transaction()` contract as the in-memory store,
  survives restart. Pass `store=SqliteStore(path)` to `OrderPlatform`.
- Dead-letter operator CLI (`python3 -m order_platform.cli`):
  `dlq list/show/replay`, `events <order-id>`, `outbox`. Replay
  re-queues into the outbox with the original event id preserved.
- Consumer-lag metrics (`platform.metrics()`): outbox depth, broker
  pending, DLQ depth, per-consumer buffered count and oldest-buffered
  age, duplicates dropped; Prometheus text exposition.
- Broker `on_dead_letter` sink so dead letters persist automatically
  when the SQLite store is in use.
- `scripts/benchmark.py` plus `docs/BENCHMARKS.md` with local,
  synthetic measurements; `docs/ARCHITECTURE.md` and
  `docs/DECISIONS.md` (5 ADRs).
- Rebuilt interactive demo: saga timeline stepper with failure
  injection and compensation, event log, projection, DLQ replay,
  lag panel.

### Changed
- Outbox relay marks rows published through the store
  (`mark_published`) when the store supports it.
- README rebuilt: feature matrix, sequence diagram, API reference,
  trade-off table, production mapping, measured performance.

### Tests
- 22 → 30 tests (SQLite durability/rollback, lag metrics, DLQ CLI
  round-trip, persisted dead letters).

## [1.0.0] - 2026-12-21

### Added
- Transactional outbox with relay and modelled crash window.
- Idempotent, order-aware consumers (dedupe + per-aggregate
  sequencing with buffering).
- Order saga (reserve → charge → ship) with reverse-order idempotent
  compensation; CQRS-lite projection read model.
- Simulated at-least-once broker: duplicate factor, seeded shuffle,
  bounded redelivery, dead-letter queue with replay.
- Interactive browser demo and CLI walkthrough. 22 tests.
