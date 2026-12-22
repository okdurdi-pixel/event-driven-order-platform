#!/usr/bin/env python3
"""Local, synthetic benchmarks for Ledgerline (in-process broker).

Measures end-to-end order throughput (place -> outbox -> relay ->
broker -> saga -> projection), the cost of duplicate delivery, and the
SQLite store vs the in-memory store. This machine, this run — see
docs/BENCHMARKS.md. Not a Kafka/Postgres number.

    python3 scripts/benchmark.py
"""
import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from order_platform import Broker, Inventory, OrderPlatform, SqliteStore  # noqa: E402


def run_orders(n, *, broker=None, store=None):
    platform = OrderPlatform(
        inventory=Inventory(stock={"sku-book": n + 1}),
        broker=broker or Broker(), store=store)
    for i in range(n):
        platform.place_order(f"order-{i}", {"sku-book": 1}, 4999)
    platform.run()
    shipped = sum(1 for v in platform.projection.values()
                  if v["status"] == "shipped")
    assert shipped == n, f"expected {n} shipped, got {shipped}"
    return platform


def bench(label, fn, n, repeats=3):
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        fn()
        times.append(time.perf_counter() - start)
    median = statistics.median(times)
    print(f"  {label:<38} {median / n * 1000:7.3f} ms/order"
          f"  ({n / median:,.0f} orders/s)")


def main():
    n = 1000
    print(f"end-to-end orders (n={n}, happy path, 4 events per order)")
    bench("in-memory store, clean delivery",
          lambda: run_orders(n), n)
    bench("in-memory store, duplicate_factor=2",
          lambda: run_orders(n, broker=Broker(duplicate_factor=2)), n)
    bench("in-memory store, shuffled delivery",
          lambda: run_orders(n, broker=Broker(shuffle_seed=7)), n)
    with tempfile.TemporaryDirectory() as tmp:
        counter = {"i": 0}

        def sqlite_run():
            counter["i"] += 1
            store = SqliteStore(Path(tmp) / f"bench-{counter['i']}.db")
            run_orders(n, store=store)
            store.close()

        bench("sqlite store (WAL), clean delivery", sqlite_run, n)
    platform = run_orders(10, broker=Broker(duplicate_factor=2))
    metrics = platform.metrics()
    print(f"sanity: 10 orders x2 delivery -> delivered={metrics.delivered} "
          f"duplicates_dropped="
          f"{sum(c.duplicates_dropped for c in metrics.consumers)} "
          f"total_lag={metrics.total_lag}")


if __name__ == "__main__":
    main()
