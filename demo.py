#!/usr/bin/env python3
"""Demo: happy path, payment decline with compensation, duplicate
delivery, out-of-order delivery, and a poison message landing in the DLQ.
No external services -- the broker is simulated in-process.
"""
import json

from order_platform import Broker, Event, Inventory, OrderPlatform, Payments
from order_platform import events as ev


def show(platform: OrderPlatform, order_id: str) -> None:
    result = platform.saga_results[order_id]
    print(f"  {order_id}: status={result.status.value} "
          f"compensated={result.compensated} reason={result.failure_reason}")
    print(f"    events: {[e.type for e in result.events]}")
    print(f"    projection: {platform.projection[order_id]}")


def main() -> None:
    print("1) Happy path + payment decline (saga compensation)")
    platform = OrderPlatform(
        inventory=Inventory(stock={"sku-book": 3, "sku-mug": 2}),
        payments=Payments(decline_orders={"order-2"}))
    platform.place_order("order-1", {"sku-book": 1}, 4999)
    platform.place_order("order-2", {"sku-mug": 1}, 1999)
    platform.run()
    show(platform, "order-1")
    show(platform, "order-2")
    print(f"  stock after: {platform.inventory.stock} "
          f"(order-2 reservation released)")

    print("\n2) Duplicate delivery (broker delivers everything twice)")
    dup = OrderPlatform(broker=Broker(duplicate_factor=2))
    dup.place_order("order-3", {"sku-book": 1}, 4999)
    dup.run()
    show(dup, "order-3")
    print(f"  charged once: {dup.payments.charged_cents('order-3')} cents; "
          f"projection dupes dropped: "
          f"{dup.projection_consumer.duplicates_dropped}")

    print("\n3) Out-of-order delivery (shuffled, seeded)")
    ooo = OrderPlatform(broker=Broker(shuffle_seed=7))
    ooo.place_order("order-4", {"sku-book": 1}, 4999)
    ooo.run()
    show(ooo, "order-4")
    print(f"  buffered-then-applied: {ooo.projection_consumer.buffered_total}, "
          f"still buffered: {ooo.projection_consumer.buffered_count}")

    print("\n4) Poison message -> dead-letter queue, then replay")
    broker = Broker(max_attempts=3)
    attempts = {"n": 0}

    def flaky(event: Event) -> None:
        attempts["n"] += 1
        if attempts["n"] <= 3:
            raise RuntimeError("downstream unavailable")
        print(f"    replay succeeded for {event.type}")

    broker.subscribe("orders", "flaky", flaky)
    broker.publish("orders", Event(type=ev.ORDER_PLACED,
                                   aggregate_id="order-5", sequence=1))
    broker.drain()
    print(f"  dead letters: {[(d.event.aggregate_id, d.attempts, d.last_error) for d in broker.dead_letters]}")
    print(f"  replaying {broker.replay_dead_letters()} dead letter(s)...")
    broker.drain()
    print(f"  broker stats: {broker.stats}")

    print("\nSample event JSON:")
    print(json.dumps(json.loads(platform.saga_results["order-1"].events[0].to_json()),
                     indent=2))


if __name__ == "__main__":
    main()
