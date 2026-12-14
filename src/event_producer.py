"""Simulated event producer for the Real-Time Streaming & Data Engineering Pipelines project.

This module generates *simulated* high-velocity events of the three kinds a
real-time data platform commonly ingests:

* IoT sensor readings (temperature, humidity, vibration),
* clickstream events (page views, clicks, add-to-cart, purchases),
* financial transactions (card payments).

IMPORTANT: all events produced here are simulated for demonstration and
testing. They are not live data from real sensors, websites, or payment
systems. In the production design (see ``spark_pipeline.py``) these events
would arrive through Apache Kafka topics fed by real source systems.

The producer deliberately injects a small, configurable proportion of
"bad" events (missing fields, out-of-range values, duplicates, late
arrivals) so that the validation, dead-letter-queue, deduplication and
late-event handling in ``stream_processor.py`` can be demonstrated and
tested end to end.
"""

from __future__ import annotations

import random
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Dict, Iterator, List, Optional

# ---------------------------------------------------------------------------
# Event schema
# ---------------------------------------------------------------------------
# Every event, whatever its source, is normalised into this common envelope
# before it enters the pipeline. A fixed envelope is what makes schema
# validation, deduplication and windowed aggregation tractable downstream.
#
#   event_id    globally unique id (used for exactly-once deduplication)
#   event_type  "iot_sensor" | "clickstream" | "transaction"
#   source_id   device id / session id / terminal id that produced the event
#   event_time  epoch seconds when the event *happened* at the source
#   ingest_time epoch seconds when the pipeline *received* the event
#   payload     source-specific measurements (see generators below)
#
# The gap between event_time and ingest_time is what "late data" means in
# stream processing: mobile devices and edge gateways buffer events and
# deliver them minutes after they occurred.

EVENT_TYPES = ("iot_sensor", "clickstream", "transaction")

# Plausible value ranges used both to generate realistic data and (in
# data_quality.py) to validate it.
SENSOR_RANGES = {
    "temperature_c": (-10.0, 45.0),
    "humidity_pct": (0.0, 100.0),
    "vibration_mm_s": (0.0, 25.0),
}

CLICKSTREAM_ACTIONS = ("page_view", "click", "add_to_cart", "purchase")
PAGES = ("/home", "/products", "/products/data-pipelines", "/pricing",
         "/blog/streaming", "/checkout", "/account")

CURRENCIES = ("GBP", "EUR", "USD")


@dataclass
class Event:
    """One normalised streaming event (the pipeline's common envelope)."""

    event_id: str
    event_type: str
    source_id: str
    event_time: float
    ingest_time: float
    payload: Dict = field(default_factory=dict)

    def to_dict(self) -> Dict:
        return asdict(self)


class SimulatedEventProducer:
    """Generates a realistic, configurable stream of simulated events.

    Parameters
    ----------
    seed:
        Random seed, so demos and tests are reproducible.
    bad_event_rate:
        Fraction of events that are deliberately corrupted (missing field,
        out-of-range value, or wrong type). These should end up in the
        dead-letter queue, never in the aggregates.
    duplicate_rate:
        Fraction of events that are re-emitted with the same ``event_id``
        (at-least-once delivery). The processor must deduplicate them so
        aggregates reflect exactly-once semantics.
    late_event_rate:
        Fraction of events whose ``event_time`` is significantly earlier
        than ``ingest_time`` (buffered devices reconnecting).
    """

    def __init__(
        self,
        seed: Optional[int] = 42,
        bad_event_rate: float = 0.03,
        duplicate_rate: float = 0.02,
        late_event_rate: float = 0.05,
    ) -> None:
        self._rng = random.Random(seed)
        self.bad_event_rate = bad_event_rate
        self.duplicate_rate = duplicate_rate
        self.late_event_rate = late_event_rate
        self._sensor_ids = [f"sensor-{i:03d}" for i in range(1, 41)]
        self._session_ids = [f"session-{i:04d}" for i in range(1, 201)]
        self._terminal_ids = [f"terminal-{i:02d}" for i in range(1, 26)]
        self._last_event: Optional[Event] = None

    # -- individual event generators -------------------------------------

    def _iot_event(self, now: float) -> Event:
        payload = {
            "temperature_c": round(self._rng.uniform(14.0, 31.0), 2),
            "humidity_pct": round(self._rng.uniform(30.0, 75.0), 2),
            "vibration_mm_s": round(abs(self._rng.gauss(2.5, 1.4)), 2),
        }
        return Event(
            event_id=str(uuid.UUID(int=self._rng.getrandbits(128))),
            event_type="iot_sensor",
            source_id=self._rng.choice(self._sensor_ids),
            event_time=now,
            ingest_time=now,
            payload=payload,
        )

    def _clickstream_event(self, now: float) -> Event:
        action = self._rng.choices(
            CLICKSTREAM_ACTIONS, weights=(55, 28, 11, 6), k=1
        )[0]
        payload = {
            "action": action,
            "page": self._rng.choice(PAGES),
            "user_id": f"user-{self._rng.randint(1, 5000):04d}",
        }
        if action == "purchase":
            payload["amount_gbp"] = round(self._rng.uniform(5.0, 450.0), 2)
        return Event(
            event_id=str(uuid.UUID(int=self._rng.getrandbits(128))),
            event_type="clickstream",
            source_id=self._rng.choice(self._session_ids),
            event_time=now,
            ingest_time=now,
            payload=payload,
        )

    def _transaction_event(self, now: float) -> Event:
        payload = {
            "amount": round(abs(self._rng.gauss(65.0, 55.0)) + 1.0, 2),
            "currency": self._rng.choice(CURRENCIES),
            "merchant_category": self._rng.choice(
                ("groceries", "transport", "retail", "utilities",
                 "hospitality", "online")
            ),
            "card_present": self._rng.random() < 0.7,
        }
        return Event(
            event_id=str(uuid.UUID(int=self._rng.getrandbits(128))),
            event_type="transaction",
            source_id=self._rng.choice(self._terminal_ids),
            event_time=now,
            ingest_time=now,
            payload=payload,
        )

    # -- corruption helpers (to exercise data-quality handling) ----------

    def _corrupt(self, event: Event) -> Event:
        """Return a deliberately invalid copy of ``event``."""
        mode = self._rng.choice(
            ("missing_field", "out_of_range", "wrong_type", "negative_amount")
        )
        payload = dict(event.payload)
        if mode == "missing_field" and payload:
            payload.pop(self._rng.choice(list(payload.keys())))
        elif mode == "out_of_range" and event.event_type == "iot_sensor":
            payload["temperature_c"] = 999.0
        elif mode == "wrong_type":
            first_key = next(iter(payload), "value")
            payload[first_key] = "not-a-number"
        elif mode == "negative_amount" and event.event_type == "transaction":
            payload["amount"] = -abs(payload.get("amount", 10.0))
        else:
            payload["temperature_c"] = 999.0
        return Event(
            event_id=event.event_id,
            event_type=event.event_type,
            source_id=event.source_id,
            event_time=event.event_time,
            ingest_time=event.ingest_time,
            payload=payload,
        )

    # -- public API -------------------------------------------------------

    def next_event(self, now: Optional[float] = None) -> Event:
        """Return the next simulated event.

        ``now`` can be supplied by tests/simulation drivers to run the
        stream on a virtual clock; otherwise wall-clock time is used.
        """
        now = time.time() if now is None else now

        # At-least-once delivery: occasionally re-emit the previous event
        # unchanged (same event_id). The processor must deduplicate it.
        if self._last_event is not None and self._rng.random() < self.duplicate_rate:
            return self._last_event

        generator = self._rng.choices(
            (self._iot_event, self._clickstream_event, self._transaction_event),
            weights=(45, 35, 20),
            k=1,
        )[0]
        event = generator(now)

        # Late arrival: the event happened earlier but only reached the
        # pipeline now (buffered device / network outage).
        if self._rng.random() < self.late_event_rate:
            event.event_time = now - self._rng.uniform(30.0, 600.0)

        # Corrupted event: should be rejected to the dead-letter queue.
        if self._rng.random() < self.bad_event_rate:
            event = self._corrupt(event)

        self._last_event = event
        return event

    def stream(
        self,
        count: int,
        start_time: Optional[float] = None,
        events_per_second: float = 50.0,
    ) -> Iterator[Event]:
        """Yield ``count`` events on a virtual clock.

        Virtual time advances by ``1 / events_per_second`` per event, which
        lets a simulation cover minutes of traffic in milliseconds of real
        time while keeping windowed-aggregation behaviour realistic.
        """
        now = time.time() if start_time is None else start_time
        step = 1.0 / events_per_second
        for _ in range(count):
            yield self.next_event(now=now)
            now += step

    def sample_batch(self, count: int = 20) -> List[Dict]:
        """Return a small list of events as plain dicts (for CSV/JSON)."""
        return [event.to_dict() for event in self.stream(count)]


if __name__ == "__main__":
    producer = SimulatedEventProducer()
    for simulated in producer.stream(5):
        print(simulated.to_dict())
