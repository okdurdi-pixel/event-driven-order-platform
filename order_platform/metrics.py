"""Consumer-lag and pipeline metrics.

"Lag" in this in-process design is not Kafka offset lag; it is the
three queues where work can actually pile up, each of which an operator
alerts on in production:

* **outbox depth** — committed events the relay has not published
  (relay down or broker unreachable);
* **broker pending** — published events not yet delivered;
* **consumer buffer** — events held by the ordering guard waiting for a
  missing predecessor, plus the age of the oldest buffered event
  (a stuck sequence looks exactly like this).

Plus the counters that prove the safety mechanisms fired: duplicates
dropped, redeliveries, dead letters.
"""
from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass(frozen=True)
class ConsumerLag:
    name: str
    applied: int
    duplicates_dropped: int
    buffered: int                 # waiting on a missing predecessor
    buffered_total: int           # ever buffered (ordering churn)
    oldest_buffered_age_s: float  # 0 when buffer is empty


@dataclass(frozen=True)
class PipelineMetrics:
    outbox_depth: int
    broker_pending: int
    published: int
    delivered: int
    redelivered: int
    dead_lettered: int
    dlq_depth: int
    consumers: tuple[ConsumerLag, ...]

    @property
    def total_lag(self) -> int:
        """Events committed but not yet applied by every consumer."""
        return (self.outbox_depth + self.broker_pending
                + sum(c.buffered for c in self.consumers))

    def to_prometheus(self) -> str:
        lines = [
            "# HELP ledgerline_outbox_depth Committed events awaiting relay",
            "# TYPE ledgerline_outbox_depth gauge",
            f"ledgerline_outbox_depth {self.outbox_depth}",
            "# HELP ledgerline_broker_pending Published events awaiting delivery",
            "# TYPE ledgerline_broker_pending gauge",
            f"ledgerline_broker_pending {self.broker_pending}",
            "# HELP ledgerline_dlq_depth Dead letters awaiting replay",
            "# TYPE ledgerline_dlq_depth gauge",
            f"ledgerline_dlq_depth {self.dlq_depth}",
            "# HELP ledgerline_events_total Broker delivery outcomes",
            "# TYPE ledgerline_events_total counter",
            f'ledgerline_events_total{{outcome="published"}} {self.published}',
            f'ledgerline_events_total{{outcome="delivered"}} {self.delivered}',
            f'ledgerline_events_total{{outcome="redelivered"}} {self.redelivered}',
            f'ledgerline_events_total{{outcome="dead_lettered"}} {self.dead_lettered}',
            "# HELP ledgerline_consumer_buffered Events held by ordering guard",
            "# TYPE ledgerline_consumer_buffered gauge",
            "# HELP ledgerline_consumer_oldest_buffered_age_seconds Age of oldest buffered event",
            "# TYPE ledgerline_consumer_oldest_buffered_age_seconds gauge",
            "# HELP ledgerline_consumer_duplicates_dropped_total Duplicates absorbed by dedupe",
            "# TYPE ledgerline_consumer_duplicates_dropped_total counter",
        ]
        for c in self.consumers:
            lines.append(
                f'ledgerline_consumer_buffered{{consumer="{c.name}"}} {c.buffered}')
            lines.append(
                "ledgerline_consumer_oldest_buffered_age_seconds"
                f'{{consumer="{c.name}"}} {c.oldest_buffered_age_s:.3f}')
            lines.append(
                "ledgerline_consumer_duplicates_dropped_total"
                f'{{consumer="{c.name}"}} {c.duplicates_dropped}')
        return "\n".join(lines) + "\n"


def consumer_lag(consumer, now: float | None = None) -> ConsumerLag:
    now = time.time() if now is None else now
    buffered_at = getattr(consumer, "buffered_at", {})
    oldest_age = (now - min(buffered_at.values())) if buffered_at else 0.0
    return ConsumerLag(
        name=consumer.name,
        applied=consumer.processed_count(),
        duplicates_dropped=consumer.duplicates_dropped,
        buffered=consumer.buffered_count,
        buffered_total=consumer.buffered_total,
        oldest_buffered_age_s=max(oldest_age, 0.0))
