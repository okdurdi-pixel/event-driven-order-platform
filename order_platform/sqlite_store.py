"""SQLite-backed store: orders + transactional outbox + event store.

Same contract as the in-memory :class:`~order_platform.outbox.Store`
(``transaction()`` with ``put_order``/``emit``, ``unpublished()``), but
the transaction is a real ``BEGIN IMMEDIATE ... COMMIT`` and state
survives process restart. It also keeps:

* ``event_store`` — every event ever emitted through the outbox, keyed
  by ``(aggregate_id, sequence)``: the audit trail / replay source.
* ``dead_letters`` — persisted DLQ entries the CLI can list and replay
  (replay re-queues the event into the outbox for the relay).
* ``processed_events`` — the durable dedupe table an idempotent
  consumer would write in the same transaction as its state change.

SQLite is the honest single-node version of the production design
(Postgres + ``SELECT ... FOR UPDATE SKIP LOCKED`` relay, or Debezium
CDC). The schema ports directly; see docs/ARCHITECTURE.md.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from .events import Event
from .outbox import OutboxRow

_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    record   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    topic            TEXT NOT NULL,
    event_id         TEXT NOT NULL UNIQUE,
    event_json       TEXT NOT NULL,
    published        INTEGER NOT NULL DEFAULT 0,
    publish_attempts INTEGER NOT NULL DEFAULT 0,
    created_at       REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox(published, id);
CREATE TABLE IF NOT EXISTS event_store (
    aggregate_id TEXT NOT NULL,
    sequence     INTEGER NOT NULL,
    event_id     TEXT NOT NULL UNIQUE,
    type         TEXT NOT NULL,
    event_json   TEXT NOT NULL,
    PRIMARY KEY (aggregate_id, sequence)
);
CREATE TABLE IF NOT EXISTS processed_events (
    consumer   TEXT NOT NULL,
    event_id   TEXT NOT NULL,
    applied_at REAL NOT NULL,
    PRIMARY KEY (consumer, event_id)
);
CREATE TABLE IF NOT EXISTS dead_letters (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    event_json  TEXT NOT NULL,
    attempts    INTEGER NOT NULL,
    last_error  TEXT NOT NULL,
    failed_at   REAL NOT NULL,
    replayed_at REAL
);
"""


@dataclass
class SqliteOutboxRow(OutboxRow):
    row_id: int = 0


class SqliteStore:
    """Drop-in durable replacement for the in-memory ``Store``."""

    def __init__(self, path: str | Path = ":memory:"):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False,
                                     isolation_level=None)  # explicit txns
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            if self.path != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.executescript(_SCHEMA)

    # -- transactional write side ---------------------------------------
    @contextmanager
    def transaction(self):
        """Order row + outbox row + event-store row commit atomically."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield _SqliteTransaction(self._conn)
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            self._conn.execute("COMMIT")

    # -- relay side ------------------------------------------------------
    def unpublished(self, limit: int = 500) -> list[SqliteOutboxRow]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM outbox WHERE published = 0 ORDER BY id LIMIT ?",
                (limit,)).fetchall()
        return [SqliteOutboxRow(topic=r["topic"],
                                event=Event.from_json(r["event_json"]),
                                published=False,
                                publish_attempts=r["publish_attempts"],
                                row_id=r["id"]) for r in rows]

    def mark_published(self, row: SqliteOutboxRow) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE outbox SET published = 1,"
                " publish_attempts = publish_attempts + 1 WHERE id = ?",
                (row.row_id,))
        row.published = True
        row.publish_attempts += 1

    def outbox_depth(self) -> int:
        with self._lock:
            return self._conn.execute(
                "SELECT COUNT(*) FROM outbox WHERE published = 0"
            ).fetchone()[0]

    # -- read side -------------------------------------------------------
    def get_order(self, order_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT record FROM orders WHERE order_id = ?",
                (order_id,)).fetchone()
        return json.loads(row["record"]) if row else None

    def events_for(self, aggregate_id: str) -> list[Event]:
        """Full ordered stream for one aggregate (audit / rebuild)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_json FROM event_store WHERE aggregate_id = ?"
                " ORDER BY sequence", (aggregate_id,)).fetchall()
        return [Event.from_json(r["event_json"]) for r in rows]

    # -- consumer dedupe -------------------------------------------------
    def mark_processed(self, consumer: str, event_id: str) -> bool:
        """True if newly recorded, False if this consumer saw it before."""
        with self._lock:
            cur = self._conn.execute(
                "INSERT OR IGNORE INTO processed_events VALUES (?, ?, ?)",
                (consumer, event_id, time.time()))
            return cur.rowcount == 1

    # -- dead letters ----------------------------------------------------
    def record_dead_letter(self, topic: str, event: Event, attempts: int,
                           last_error: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO dead_letters (topic, event_id, event_json,"
                " attempts, last_error, failed_at) VALUES (?, ?, ?, ?, ?, ?)",
                (topic, event.event_id, event.to_json(), attempts,
                 last_error, time.time()))
            return int(cur.lastrowid)

    def dead_letters(self, *, include_replayed: bool = False) -> list[dict]:
        where = "" if include_replayed else "WHERE replayed_at IS NULL"
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM dead_letters {where} ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def replay_dead_letter(self, letter_id: int) -> bool:
        """Re-queue a dead letter into the outbox for the relay.

        The event keeps its original id and sequence, so idempotent
        consumers that already applied it drop the replay — replaying
        is safe even if the original failure was ambiguous.
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM dead_letters WHERE id = ? AND replayed_at IS NULL",
                (letter_id,)).fetchone()
            if row is None:
                return False
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Fresh outbox row: suffix the event_id uniqueness by
                # deleting any prior outbox row for this event first.
                self._conn.execute("DELETE FROM outbox WHERE event_id = ?",
                                   (row["event_id"],))
                self._conn.execute(
                    "INSERT INTO outbox (topic, event_id, event_json,"
                    " created_at) VALUES (?, ?, ?, ?)",
                    (row["topic"], row["event_id"], row["event_json"],
                     time.time()))
                self._conn.execute(
                    "UPDATE dead_letters SET replayed_at = ? WHERE id = ?",
                    (time.time(), letter_id))
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            self._conn.execute("COMMIT")
            return True

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class _SqliteTransaction:
    def __init__(self, conn: sqlite3.Connection):
        self._conn = conn

    def put_order(self, order_id: str, record: dict) -> None:
        self._conn.execute(
            "INSERT INTO orders (order_id, record) VALUES (?, ?)"
            " ON CONFLICT(order_id) DO UPDATE SET record = excluded.record",
            (order_id, json.dumps(record, sort_keys=True)))

    def emit(self, topic: str, event: Event) -> None:
        self._conn.execute(
            "INSERT INTO outbox (topic, event_id, event_json, created_at)"
            " VALUES (?, ?, ?, ?)",
            (topic, event.event_id, event.to_json(), time.time()))
        self._conn.execute(
            "INSERT OR IGNORE INTO event_store"
            " (aggregate_id, sequence, event_id, type, event_json)"
            " VALUES (?, ?, ?, ?, ?)",
            (event.aggregate_id, event.sequence, event.event_id,
             event.type, event.to_json()))
