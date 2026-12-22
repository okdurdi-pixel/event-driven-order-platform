"""Idempotent, order-aware consumer wrapper.

Two guards, because at-least-once brokers give you both problems:

1. **Dedupe by event_id** -- a redelivered event is acknowledged
   without re-running the handler (no double charge, no double ship).
2. **Per-aggregate sequencing** -- an event that arrives ahead of its
   predecessor is buffered, not applied; when the gap fills, buffered
   events drain in order. A permanently missing predecessor leaves
   events buffered (visible via ``buffered_count``) rather than
   silently corrupting state -- in production you'd alert on buffer age
   and eventually route to the DLQ.

The processed-id set is the in-memory analogue of a
``processed_events(event_id PRIMARY KEY)`` table written in the same
transaction as the handler's state change.
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict
from typing import Callable

from .events import Event


class IdempotentConsumer:
    def __init__(self, name: str, handler: Callable[[Event], None],
                 *, enforce_order: bool = True):
        self.name = name
        self._handler = handler
        self.enforce_order = enforce_order
        self._lock = threading.Lock()
        self._processed_ids: set[str] = set()
        self._next_sequence: dict[str, int] = defaultdict(lambda: 1)
        self._buffer: dict[str, dict[int, Event]] = defaultdict(dict)
        self.applied: list[Event] = []
        self.duplicates_dropped = 0
        self.buffered_total = 0
        self.buffered_at: dict[str, float] = {}  # event_id -> wall time

    def __call__(self, event: Event) -> None:
        with self._lock:
            if event.event_id in self._processed_ids:
                self.duplicates_dropped += 1
                return
            if self.enforce_order:
                expected = self._next_sequence[event.aggregate_id]
                if event.sequence > expected:
                    if event.sequence not in self._buffer[event.aggregate_id]:
                        self._buffer[event.aggregate_id][event.sequence] = event
                        self.buffered_total += 1
                        self.buffered_at[event.event_id] = time.time()
                    else:
                        self.duplicates_dropped += 1
                    return
                if event.sequence < expected:
                    # Already applied a later sequence; this is a stale dupe
                    # with a fresh id (e.g. republished). Drop it.
                    self.duplicates_dropped += 1
                    return
            self._apply(event)
            self._drain_buffer(event.aggregate_id)

    def _apply(self, event: Event) -> None:
        # Handler first: if it raises, nothing is marked processed and
        # the broker redelivers / dead-letters. Marking before applying
        # would turn a transient failure into silent data loss.
        self._handler(event)
        self._processed_ids.add(event.event_id)
        self.applied.append(event)
        self._next_sequence[event.aggregate_id] = event.sequence + 1

    def _drain_buffer(self, aggregate_id: str) -> None:
        buffer = self._buffer[aggregate_id]
        while self._next_sequence[aggregate_id] in buffer:
            nxt = buffer.pop(self._next_sequence[aggregate_id])
            self.buffered_at.pop(nxt.event_id, None)
            if nxt.event_id in self._processed_ids:
                self._next_sequence[aggregate_id] += 1
                continue
            self._apply(nxt)

    @property
    def buffered_count(self) -> int:
        with self._lock:
            return sum(len(b) for b in self._buffer.values())

    def processed_count(self) -> int:
        return len(self._processed_ids)
