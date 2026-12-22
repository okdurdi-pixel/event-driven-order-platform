# Benchmarks (local, synthetic)

Reproduce: `python3 scripts/benchmark.py`. In-process simulated
broker, no network, no Kafka/Postgres. Machine: shared-CPU Linux VM
(AMD EPYC host), Python 3.12.3, run 2026-12-21. Order-of-magnitude
only; shared CPU variance is large.

## Results (one local run, 1,000 orders, 4 events per order)

```text
  in-memory store, clean delivery          0.329 ms/order  (3,038 orders/s)
  in-memory store, duplicate_factor=2      0.329 ms/order  (3,042 orders/s)
  in-memory store, shuffled delivery       0.321 ms/order  (3,119 orders/s)
  sqlite store (WAL), clean delivery       1.303 ms/order  (767 orders/s)
sanity: 10 orders x2 delivery -> delivered=160 duplicates_dropped=50 total_lag=0
```

## Reading these numbers

- **~3,000 orders/s end-to-end** (place → outbox → relay → broker →
  saga → projection) says the in-process mechanics are not the
  bottleneck; a real deployment is bounded by Postgres/Kafka and the
  payment provider, none of which are measured here.
- **Duplicate and shuffled delivery cost ~nothing extra** at this
  scale: dedupe is a set lookup and buffering is a dict insert. The
  safety mechanisms are cheap; skipping them buys no performance.
- **SQLite durability costs ~4x** (1.30 vs 0.33 ms/order): one
  transaction per order plus relay mark-published updates, WAL mode.
  Still ~770 orders/s single-threaded, which is the honest price of
  surviving a restart.
- The sanity line is the correctness check behind the speed: with
  every event delivered twice, 50 duplicates were absorbed and lag
  returned to zero.

## What is not claimed

No Kafka, SQS, or Postgres throughput; no multi-process or
multi-partition behaviour; no payment-provider latency. The benchmark
compares this code's own configurations against each other.
