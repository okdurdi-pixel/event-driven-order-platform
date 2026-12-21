import unittest

from order_platform import (Broker, Event, IdempotentConsumer, Inventory,
                            OrderPlatform, Payments, Store)
from order_platform import events as ev
from order_platform.outbox import OutboxRelay
from order_platform.saga import OrderSaga, OrderStatus


def evt(type_, agg="o1", seq=1, **payload):
    return Event(type=type_, aggregate_id=agg, sequence=seq, payload=payload)


class TestOutbox(unittest.TestCase):
    def test_transaction_commits_order_and_event_together(self):
        store = Store()
        with store.transaction() as tx:
            tx.put_order("o1", {"status": "placed"})
            tx.emit("orders", evt(ev.ORDER_PLACED))
        self.assertIn("o1", store.orders)
        self.assertEqual(len(store.unpublished()), 1)

    def test_transaction_rolls_back_both_on_error(self):
        store = Store()
        with self.assertRaises(RuntimeError):
            with store.transaction() as tx:
                tx.put_order("o1", {"status": "placed"})
                tx.emit("orders", evt(ev.ORDER_PLACED))
                raise RuntimeError("db failure")
        self.assertEqual(store.orders, {})
        self.assertEqual(store.outbox, [])

    def test_relay_publishes_and_marks(self):
        store, broker = Store(), Broker()
        with store.transaction() as tx:
            tx.emit("orders", evt(ev.ORDER_PLACED))
        relay = OutboxRelay(store, broker)
        self.assertEqual(relay.run_once(), 1)
        self.assertEqual(relay.run_once(), 0)
        self.assertEqual(broker.pending(), 1)

    def test_relay_crash_republishes_duplicate(self):
        store, broker = Store(), Broker()
        with store.transaction() as tx:
            tx.emit("orders", evt(ev.ORDER_PLACED))
        relay = OutboxRelay(store, broker)
        with self.assertRaises(RuntimeError):
            relay.run_once(crash_after_publish=True)
        self.assertEqual(relay.run_once(), 1)      # same row again
        self.assertEqual(broker.pending(), 2)       # duplicate on the wire


class TestIdempotentConsumer(unittest.TestCase):
    def test_duplicate_event_applied_once(self):
        seen = []
        consumer = IdempotentConsumer("c", seen.append)
        e = evt(ev.ORDER_PLACED)
        consumer(e)
        consumer(e)
        consumer(e)
        self.assertEqual(len(seen), 1)
        self.assertEqual(consumer.duplicates_dropped, 2)

    def test_out_of_order_buffered_then_drained_in_order(self):
        seen = []
        consumer = IdempotentConsumer("c", lambda e: seen.append(e.sequence))
        consumer(evt(ev.PAYMENT_CHARGED, seq=3))
        consumer(evt(ev.INVENTORY_RESERVED, seq=2))
        self.assertEqual(seen, [])
        self.assertEqual(consumer.buffered_count, 2)
        consumer(evt(ev.ORDER_PLACED, seq=1))
        self.assertEqual(seen, [1, 2, 3])
        self.assertEqual(consumer.buffered_count, 0)

    def test_stale_sequence_with_new_id_dropped(self):
        seen = []
        consumer = IdempotentConsumer("c", seen.append)
        consumer(evt(ev.ORDER_PLACED, seq=1))
        consumer(evt(ev.ORDER_PLACED, seq=1))  # republished, different id
        self.assertEqual(len(seen), 1)

    def test_handler_failure_not_marked_processed(self):
        calls = {"n": 0}

        def flaky(e):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("transient")

        consumer = IdempotentConsumer("c", flaky)
        e = evt(ev.ORDER_PLACED)
        with self.assertRaises(RuntimeError):
            consumer(e)
        consumer(e)  # redelivery succeeds
        self.assertEqual(consumer.processed_count(), 1)

    def test_ordering_is_per_aggregate(self):
        seen = []
        consumer = IdempotentConsumer(
            "c", lambda e: seen.append((e.aggregate_id, e.sequence)))
        consumer(evt(ev.ORDER_PLACED, agg="a", seq=2))   # buffered for a
        consumer(evt(ev.ORDER_PLACED, agg="b", seq=1))   # b unaffected
        self.assertEqual(seen, [("b", 1)])


class TestBrokerDLQ(unittest.TestCase):
    def test_poison_message_dead_letters_after_max_attempts(self):
        broker = Broker(max_attempts=3)
        broker.subscribe("t", "bad", lambda e: (_ for _ in ()).throw(
            RuntimeError("always fails")))
        broker.publish("t", evt(ev.ORDER_PLACED))
        broker.drain()
        self.assertEqual(len(broker.dead_letters), 1)
        self.assertEqual(broker.dead_letters[0].attempts, 3)
        self.assertIn("always fails", broker.dead_letters[0].last_error)

    def test_transient_failure_redelivers_and_succeeds(self):
        broker = Broker(max_attempts=3)
        calls = {"n": 0}

        def flaky(e):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("transient")

        broker.subscribe("t", "flaky", flaky)
        broker.publish("t", evt(ev.ORDER_PLACED))
        broker.drain()
        self.assertEqual(broker.dead_letters, [])
        self.assertEqual(broker.stats.redelivered, 2)

    def test_dead_letter_replay(self):
        broker = Broker(max_attempts=1)
        state = {"fail": True, "seen": 0}

        def handler(e):
            if state["fail"]:
                raise RuntimeError("down")
            state["seen"] += 1

        broker.subscribe("t", "h", handler)
        broker.publish("t", evt(ev.ORDER_PLACED))
        broker.drain()
        self.assertEqual(len(broker.dead_letters), 1)
        state["fail"] = False
        self.assertEqual(broker.replay_dead_letters(), 1)
        broker.drain()
        self.assertEqual(state["seen"], 1)


class TestSaga(unittest.TestCase):
    def setUp(self):
        self.inventory = Inventory(stock={"sku": 2})
        self.payments = Payments()

    def test_happy_path_ships_with_gapless_sequence(self):
        saga = OrderSaga(self.inventory, self.payments)
        r = saga.execute("o1", {"sku": 1}, 1000)
        self.assertEqual(r.status, OrderStatus.SHIPPED)
        self.assertEqual([e.sequence for e in r.events], [1, 2, 3, 4])
        self.assertEqual(self.inventory.stock["sku"], 1)

    def test_payment_decline_releases_inventory(self):
        self.payments.decline_orders.add("o1")
        saga = OrderSaga(self.inventory, self.payments)
        r = saga.execute("o1", {"sku": 1}, 1000)
        self.assertEqual(r.status, OrderStatus.CANCELLED)
        self.assertEqual(r.compensated, ["release_inventory"])
        self.assertEqual(self.inventory.stock["sku"], 2)  # restored
        self.assertEqual(self.payments.charged_cents("o1"), 0)

    def test_shipping_failure_refunds_then_releases(self):
        saga = OrderSaga(self.inventory, self.payments,
                         fail_shipping_for={"o1"})
        r = saga.execute("o1", {"sku": 1}, 1000)
        self.assertEqual(r.status, OrderStatus.CANCELLED)
        # Reverse order: refund (step 2) before release (step 1)
        self.assertEqual(r.compensated, ["refund", "release_inventory"])
        self.assertTrue(self.payments.is_refunded("o1"))
        self.assertEqual(self.inventory.stock["sku"], 2)

    def test_insufficient_stock_no_compensation_needed(self):
        saga = OrderSaga(self.inventory, self.payments)
        r = saga.execute("o1", {"sku": 99}, 1000)
        self.assertEqual(r.status, OrderStatus.CANCELLED)
        self.assertEqual(r.compensated, [])
        self.assertEqual(self.inventory.stock["sku"], 2)

    def test_compensations_idempotent(self):
        saga = OrderSaga(self.inventory, self.payments,
                         fail_shipping_for={"o1"})
        saga.execute("o1", {"sku": 1}, 1000)
        self.assertFalse(self.payments.refund("o1"))       # already refunded
        self.assertFalse(self.inventory.release("o1"))     # already released
        self.assertEqual(self.inventory.stock["sku"], 2)


class TestPlatformEndToEnd(unittest.TestCase):
    def test_happy_path_projection_shipped(self):
        p = OrderPlatform()
        p.place_order("o1", {"sku-book": 1}, 4999)
        p.run()
        self.assertEqual(p.projection["o1"]["status"], "shipped")
        self.assertEqual(p.projection["o1"]["history"],
                         [ev.ORDER_PLACED, ev.INVENTORY_RESERVED,
                          ev.PAYMENT_CHARGED, ev.ORDER_SHIPPED])

    def test_duplicate_delivery_charges_once(self):
        p = OrderPlatform(broker=Broker(duplicate_factor=3))
        p.place_order("o1", {"sku-book": 1}, 4999)
        p.run()
        self.assertEqual(p.payments.charged_cents("o1"), 4999)
        self.assertEqual(p.projection["o1"]["status"], "shipped")
        self.assertEqual(len(p.projection["o1"]["history"]), 4)
        self.assertGreater(p.projection_consumer.duplicates_dropped, 0)

    def test_out_of_order_delivery_projection_still_correct(self):
        p = OrderPlatform(broker=Broker(shuffle_seed=3))
        p.place_order("o1", {"sku-book": 1}, 4999)
        p.run()
        self.assertEqual(p.projection["o1"]["history"],
                         [ev.ORDER_PLACED, ev.INVENTORY_RESERVED,
                          ev.PAYMENT_CHARGED, ev.ORDER_SHIPPED])
        self.assertEqual(p.projection_consumer.buffered_count, 0)

    def test_declined_order_cancelled_in_projection(self):
        p = OrderPlatform(payments=Payments(decline_orders={"o1"}))
        p.place_order("o1", {"sku-book": 1}, 4999)
        p.run()
        self.assertEqual(p.projection["o1"]["status"], "cancelled")
        self.assertEqual(p.inventory.stock["sku-book"], 10)

    def test_event_json_round_trip(self):
        e = evt(ev.ORDER_PLACED, items={"sku": 1})
        self.assertEqual(Event.from_json(e.to_json()), e)


if __name__ == "__main__":
    unittest.main()
