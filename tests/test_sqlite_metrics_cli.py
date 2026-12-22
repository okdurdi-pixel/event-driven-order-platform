"""v1.1 additions: SQLite store, lag metrics, DLQ CLI."""
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from order_platform import (Broker, Event, Inventory, OrderPlatform,
                            Payments, SqliteStore)
from order_platform import cli
from order_platform import events as ev


class TestSqliteStore(unittest.TestCase):
    def test_order_and_outbox_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "orders.db"
            platform = OrderPlatform(store=SqliteStore(path))
            platform.place_order("order-1", {"sku-book": 1}, 4999)
            # Simulate a crash before the relay ran: new store, same file.
            reopened = SqliteStore(path)
            self.assertEqual(reopened.outbox_depth(), 1)
            self.assertEqual(reopened.get_order("order-1")["status"], "placed")
            stream = reopened.events_for("order-1")
            self.assertEqual([e.type for e in stream], ["OrderPlaced"])
            reopened.close()

    def test_transaction_rolls_back_both_writes(self):
        store = SqliteStore()
        with self.assertRaises(RuntimeError):
            with store.transaction() as tx:
                tx.put_order("order-x", {"order_id": "order-x"})
                tx.emit("orders", Event(type=ev.ORDER_PLACED,
                                        aggregate_id="order-x", sequence=1))
                raise RuntimeError("boom")
        self.assertIsNone(store.get_order("order-x"))
        self.assertEqual(store.outbox_depth(), 0)
        self.assertEqual(store.events_for("order-x"), [])

    def test_full_platform_run_on_sqlite(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = SqliteStore(Path(tmp) / "orders.db")
            platform = OrderPlatform(
                inventory=Inventory(stock={"sku-book": 3}),
                payments=Payments(decline_orders={"order-2"}), store=store)
            platform.place_order("order-1", {"sku-book": 1}, 4999)
            platform.place_order("order-2", {"sku-book": 1}, 4999)
            platform.run()
            self.assertEqual(platform.projection["order-1"]["status"],
                             "shipped")
            self.assertEqual(platform.projection["order-2"]["status"],
                             "cancelled")
            self.assertEqual(store.outbox_depth(), 0)
            store.close()

    def test_processed_events_dedupe_table(self):
        store = SqliteStore()
        self.assertTrue(store.mark_processed("projection", "evt-1"))
        self.assertFalse(store.mark_processed("projection", "evt-1"))
        self.assertTrue(store.mark_processed("saga", "evt-1"))


class TestLagMetrics(unittest.TestCase):
    def test_metrics_snapshot_after_run(self):
        platform = OrderPlatform(broker=Broker(duplicate_factor=2))
        platform.place_order("order-1", {"sku-book": 1}, 4999)
        before = platform.metrics()
        self.assertEqual(before.outbox_depth, 1)
        self.assertGreater(before.total_lag, 0)
        platform.run()
        after = platform.metrics()
        self.assertEqual(after.outbox_depth, 0)
        self.assertEqual(after.broker_pending, 0)
        self.assertEqual(after.total_lag, 0)
        projection = [c for c in after.consumers
                      if c.name == "order-projection"][0]
        self.assertGreater(projection.duplicates_dropped, 0)
        text = after.to_prometheus()
        self.assertIn("ledgerline_outbox_depth 0", text)
        self.assertIn('consumer="order-projection"', text)

    def test_buffered_event_shows_as_lag_with_age(self):
        platform = OrderPlatform()
        # Deliver seq 2 without seq 1: ordering guard buffers it.
        platform.projection_consumer(Event(
            type=ev.INVENTORY_RESERVED, aggregate_id="order-9", sequence=2))
        metrics = platform.metrics()
        projection = [c for c in metrics.consumers
                      if c.name == "order-projection"][0]
        self.assertEqual(projection.buffered, 1)
        self.assertGreaterEqual(projection.oldest_buffered_age_s, 0.0)
        self.assertEqual(metrics.total_lag, 1)


class TestDlqCli(unittest.TestCase):
    def _seed_dlq(self, path):
        store = SqliteStore(path)
        event = Event(type=ev.ORDER_PLACED, aggregate_id="order-5",
                      sequence=1, payload={"items": {"sku-book": 1},
                                           "amount_cents": 4999})
        letter_id = store.record_dead_letter(
            "orders", event, attempts=3,
            last_error="RuntimeError: downstream unavailable")
        store.close()
        return letter_id

    def test_list_show_replay_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "orders.db")
            letter_id = self._seed_dlq(path)

            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(cli.main(["--db", path, "dlq", "list"]), 0)
            self.assertIn("order-5", out.getvalue())
            self.assertIn("downstream unavailable", out.getvalue())

            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(
                    cli.main(["--db", path, "dlq", "show", str(letter_id)]), 0)
            self.assertIn('"OrderPlaced"', out.getvalue())

            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(
                    cli.main(["--db", path, "dlq", "replay", str(letter_id)]),
                    0)
            self.assertIn("re-queued 1", out.getvalue())

            store = SqliteStore(path)
            self.assertEqual(store.dead_letters(), [])       # replayed
            self.assertEqual(store.outbox_depth(), 1)        # back in outbox
            self.assertFalse(store.replay_dead_letter(letter_id))  # idempotent
            store.close()

    def test_broker_dead_letters_persist_via_platform(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = SqliteStore(Path(tmp) / "orders.db")
            broker = Broker(max_attempts=2)
            platform = OrderPlatform(broker=broker, store=store)

            def always_fail(event):
                raise RuntimeError("poison")

            broker.subscribe("orders", "broken", always_fail)
            platform.place_order("order-7", {"sku-book": 1}, 4999)
            platform.run()
            letters = store.dead_letters()
            self.assertTrue(letters)
            self.assertIn("poison", letters[0]["last_error"])
            self.assertGreaterEqual(platform.metrics().dlq_depth, 1)
            store.close()


if __name__ == "__main__":
    unittest.main()
