"""Core stream-processing engine (Python simulation of the production design).

This module implements, in plain Python, the same processing semantics the
production design gets from Apache Spark Structured Streaming:

* **Validation + dead-letter queue** — invalid events are diverted with a
  reason code (see ``data_quality.py``) and never reach the aggregates.
* **Exactly-once deduplication** — sources deliver at-least-once, so the
  processor remembers recently seen ``event_id`` values and drops repeats.
  Aggregates therefore reflect each event exactly once.
* **Event-time tumbling windows** — events are aggregated into fixed
  windows (default 60 seconds) based on when they *happened*
  (``event_time``), not when they arrived.
* **Watermark / late data** — a watermark tracks how complete the stream
  is. Events arriving later than ``allowed_lateness_seconds`` behind the
  watermark are counted as late-dropped instead of reopening closed
  windows forever; events within the allowance still update their window.
* **Windowed aggregates** — per window and event type: event count, plus
  type-specific measures (average temperature, purchase revenue,
  transaction total, unique sources).

The class is deliberately dependency-free so the semantics can be unit
tested precisely. ``spark_pipeline.py`` shows how the same logic maps onto
Spark Structured Streaming + Kafka in production.
"""

from __future__ import annotations

from collections import OrderedDict, defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from data_quality import QualityReport, validate_event
from event_producer import Event


@dataclass
class WindowAggregate:
    """Aggregates for one (window, event_type) pair."""

    window_start: float
    window_end: float
    event_type: str
    count: int = 0
    sources: set = field(default_factory=set)
    # IoT measures
    temperature_sum: float = 0.0
    humidity_sum: float = 0.0
    max_vibration: float = 0.0
    # Clickstream measures
    purchases: int = 0
    purchase_revenue_gbp: float = 0.0
    # Transaction measures
    transaction_total: float = 0.0

    def add(self, event: Event) -> None:
        self.count += 1
        self.sources.add(event.source_id)
        payload = event.payload
        if event.event_type == "iot_sensor":
            self.temperature_sum += float(payload["temperature_c"])
            self.humidity_sum += float(payload["humidity_pct"])
            self.max_vibration = max(
                self.max_vibration, float(payload["vibration_mm_s"])
            )
        elif event.event_type == "clickstream":
            if payload.get("action") == "purchase":
                self.purchases += 1
                self.purchase_revenue_gbp += float(payload.get("amount_gbp", 0.0))
        elif event.event_type == "transaction":
            self.transaction_total += float(payload["amount"])

    def as_dict(self) -> Dict:
        result = {
            "window_start": self.window_start,
            "window_end": self.window_end,
            "event_type": self.event_type,
            "count": self.count,
            "unique_sources": len(self.sources),
        }
        if self.event_type == "iot_sensor" and self.count:
            result["avg_temperature_c"] = round(self.temperature_sum / self.count, 2)
            result["avg_humidity_pct"] = round(self.humidity_sum / self.count, 2)
            result["max_vibration_mm_s"] = round(self.max_vibration, 2)
        if self.event_type == "clickstream":
            result["purchases"] = self.purchases
            result["purchase_revenue_gbp"] = round(self.purchase_revenue_gbp, 2)
        if self.event_type == "transaction":
            result["transaction_total"] = round(self.transaction_total, 2)
        return result


@dataclass
class DeadLetter:
    """An invalid event plus why it was rejected (the DLQ record)."""

    event: Event
    reasons: List[str]


class StreamProcessor:
    """Stateful stream processor: validate → deduplicate → window → aggregate.

    Parameters
    ----------
    window_seconds:
        Length of the tumbling aggregation windows.
    allowed_lateness_seconds:
        How far behind the watermark an event may arrive and still be
        counted in its window. Later events are late-dropped.
    dedup_capacity:
        Maximum number of event ids remembered for deduplication. In
        production this state lives in Spark's state store / a key-value
        store with a TTL; here an LRU-bounded dict models the same idea.
    """

    def __init__(
        self,
        window_seconds: float = 60.0,
        allowed_lateness_seconds: float = 120.0,
        dedup_capacity: int = 100_000,
    ) -> None:
        self.window_seconds = window_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.dedup_capacity = dedup_capacity

        self.quality = QualityReport()
        self.dead_letter_queue: List[DeadLetter] = []
        self._seen_ids: "OrderedDict[str, None]" = OrderedDict()
        self._windows: Dict[Tuple[float, str], WindowAggregate] = {}
        self._max_event_time_seen: Optional[float] = None
        # Reason-code histogram for the data-quality dashboard.
        self.rejection_reasons: Dict[str, int] = defaultdict(int)

    # -- watermark ---------------------------------------------------------

    @property
    def watermark(self) -> Optional[float]:
        """Current watermark: event-times before this are considered late.

        The watermark is ``max_event_time_seen - allowed_lateness``. It is
        the processor's statement that "I believe the stream is complete up
        to this point", which is what allows windows to be finalised.
        """
        if self._max_event_time_seen is None:
            return None
        return self._max_event_time_seen - self.allowed_lateness_seconds

    def _window_start(self, event_time: float) -> float:
        return (event_time // self.window_seconds) * self.window_seconds

    # -- main entry point ---------------------------------------------------

    def process(self, event: Event) -> str:
        """Process one event. Returns its disposition:

        ``"accepted"``, ``"rejected"`` (DLQ), ``"duplicate"`` or
        ``"late_dropped"``.
        """
        self.quality.received += 1

        # 1. Validate first: corrupt data must never reach state/aggregates.
        result = validate_event(event)
        if not result.is_valid:
            self.quality.rejected += 1
            for reason in result.reasons:
                self.rejection_reasons[reason] += 1
            self.dead_letter_queue.append(
                DeadLetter(event=event, reasons=result.reasons)
            )
            return "rejected"

        # 2. Deduplicate: at-least-once delivery in, exactly-once out.
        if event.event_id in self._seen_ids:
            self.quality.duplicates += 1
            self._seen_ids.move_to_end(event.event_id)
            return "duplicate"
        self._seen_ids[event.event_id] = None
        if len(self._seen_ids) > self.dedup_capacity:
            self._seen_ids.popitem(last=False)  # evict least-recently seen

        # 3. Late-data check against the watermark *before* this event
        #    advances it (an event is never late relative to itself).
        watermark = self.watermark
        if watermark is not None and event.event_time < watermark:
            self.quality.late_dropped += 1
            return "late_dropped"

        # 4. Accept: advance the watermark clock and update the window.
        if (
            self._max_event_time_seen is None
            or event.event_time > self._max_event_time_seen
        ):
            self._max_event_time_seen = event.event_time

        start = self._window_start(event.event_time)
        key = (start, event.event_type)
        aggregate = self._windows.get(key)
        if aggregate is None:
            aggregate = WindowAggregate(
                window_start=start,
                window_end=start + self.window_seconds,
                event_type=event.event_type,
            )
            self._windows[key] = aggregate
        aggregate.add(event)
        self.quality.valid += 1
        return "accepted"

    def process_many(self, events) -> Dict[str, int]:
        """Process an iterable of events; return disposition counts."""
        counts: Dict[str, int] = defaultdict(int)
        for event in events:
            counts[self.process(event)] += 1
        return dict(counts)

    # -- outputs --------------------------------------------------------------

    def window_results(self) -> List[Dict]:
        """All window aggregates, ordered by window then event type."""
        return [
            self._windows[key].as_dict()
            for key in sorted(self._windows.keys())
        ]

    def finalised_windows(self) -> List[Dict]:
        """Windows whose end is behind the watermark (safe to publish).

        In production these are the rows written to Delta Lake / Snowflake
        for dashboards; later windows may still receive allowed-late data.
        """
        watermark = self.watermark
        if watermark is None:
            return []
        return [
            row for row in self.window_results() if row["window_end"] <= watermark
        ]

    def summary(self) -> Dict:
        """Headline counters for dashboards and evidence generation."""
        return {
            **self.quality.as_dict(),
            "windows": len(self._windows),
            "dead_letter_queue_size": len(self.dead_letter_queue),
            "rejection_reasons": dict(self.rejection_reasons),
            "watermark": self.watermark,
        }


if __name__ == "__main__":
    from event_producer import SimulatedEventProducer

    producer = SimulatedEventProducer(seed=42)
    processor = StreamProcessor()
    # Five virtual minutes at 50 events/second.
    dispositions = processor.process_many(
        producer.stream(15_000, start_time=1_700_000_000.0)
    )
    print("Dispositions:", dispositions)
    print("Summary:", processor.summary())
    for row in processor.window_results()[:6]:
        print(row)
