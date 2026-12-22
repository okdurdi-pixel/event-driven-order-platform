"""Simulated message broker with at-least-once delivery and a DLQ.

Deliberately models the failure modes of real brokers (Kafka/SQS):
duplicates (``duplicate_factor``), out-of-order delivery (``shuffle``
with a seed), consumer failures with bounded redelivery, and a
dead-letter queue after ``max_attempts``. Delivery is synchronous and
deterministic so tests can reproduce exactly what happened.
"""
from __future__ import annotations

import random
import threading
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Callable

from .events import Event

Handler = Callable[[Event], None]


@dataclass
class DeadLetter:
    event: Event
    topic: str
    attempts: int
    last_error: str


@dataclass
class BrokerStats:
    published: int = 0
    delivered: int = 0
    redelivered: int = 0
    dead_lettered: int = 0


@dataclass
class Broker:
    max_attempts: int = 3
    duplicate_factor: int = 1          # >1 simulates at-least-once dupes
    shuffle_seed: int | None = None    # set to simulate out-of-order
    _subscribers: dict[str, list[tuple[str, Handler]]] = field(
        default_factory=lambda: defaultdict(list))
    _queue: deque[tuple[str, Event]] = field(default_factory=deque)
    _lock: threading.Lock = field(default_factory=threading.Lock)
    dead_letters: list[DeadLetter] = field(default_factory=list)
    on_dead_letter: Callable[[str, Event, int, str], None] | None = None
    stats: BrokerStats = field(default_factory=BrokerStats)

    def subscribe(self, topic: str, name: str, handler: Handler) -> None:
        self._subscribers[topic].append((name, handler))

    def publish(self, topic: str, event: Event) -> None:
        with self._lock:
            for _ in range(self.duplicate_factor):
                self._queue.append((topic, event))
            self.stats.published += 1

    def pending(self) -> int:
        return len(self._queue)

    def drain(self, max_rounds: int = 100) -> BrokerStats:
        """Deliver until the queue is empty (handlers may publish more)."""
        for _ in range(max_rounds):
            with self._lock:
                batch = list(self._queue)
                self._queue.clear()
            if not batch:
                break
            if self.shuffle_seed is not None:
                random.Random(self.shuffle_seed).shuffle(batch)
            for topic, event in batch:
                self._deliver(topic, event)
        return self.stats

    def _deliver(self, topic: str, event: Event) -> None:
        for _name, handler in list(self._subscribers.get(topic, [])):
            attempts = 0
            while True:
                attempts += 1
                try:
                    handler(event)
                    self.stats.delivered += 1
                    break
                except Exception as exc:  # consumer failure -> redeliver/DLQ
                    if attempts >= self.max_attempts:
                        self.dead_letters.append(DeadLetter(
                            event=event, topic=topic, attempts=attempts,
                            last_error=f"{type(exc).__name__}: {exc}"))
                        self.stats.dead_lettered += 1
                        if self.on_dead_letter is not None:
                            self.on_dead_letter(topic, event, attempts,
                                                f"{type(exc).__name__}: {exc}")
                        break
                    self.stats.redelivered += 1

    def replay_dead_letters(self) -> int:
        """Re-queue DLQ entries (e.g. after fixing the consumer)."""
        letters, self.dead_letters = self.dead_letters, []
        for letter in letters:
            self.publish(letter.topic, letter.event)
        return len(letters)
