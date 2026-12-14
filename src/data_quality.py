"""Data-quality validation for the streaming pipeline.

Every event is validated *before* it is allowed into an aggregate. This is
the single most important design decision in a real-time pipeline: once a
corrupt record has been folded into a running sum or average, it is almost
impossible to remove. Invalid events are therefore diverted to a
dead-letter queue (DLQ) with a machine-readable reason code, where they can
be inspected, fixed at the source, and replayed — instead of silently
poisoning dashboards.

Checks performed here mirror what a production platform would enforce with
a schema registry (e.g. Confluent Schema Registry / AWS Glue Schema
Registry) plus application-level rules:

1. Envelope/schema checks  — required fields present, correct types,
   known event type, non-empty identifiers.
2. Payload checks          — required measurements present per event type,
   numeric types, plausible value ranges, known enum values.
3. Temporal checks         — event_time not in the future beyond a small
   clock-skew allowance; ingest_time not before event_time.

Deduplication and late-event (watermark) handling live in
``stream_processor.py`` because they depend on pipeline state, whereas the
checks here are pure functions of a single event.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional

from event_producer import CLICKSTREAM_ACTIONS, CURRENCIES, EVENT_TYPES, Event

# Plausible physical/business ranges. Values outside these bounds indicate a
# faulty sensor, a broken client, or corrupted data — not real signal.
RANGES = {
    "temperature_c": (-40.0, 60.0),
    "humidity_pct": (0.0, 100.0),
    "vibration_mm_s": (0.0, 50.0),
    "amount": (0.0, 100_000.0),
    "amount_gbp": (0.0, 100_000.0),
}

REQUIRED_PAYLOAD_FIELDS = {
    "iot_sensor": ("temperature_c", "humidity_pct", "vibration_mm_s"),
    "clickstream": ("action", "page", "user_id"),
    "transaction": ("amount", "currency", "merchant_category"),
}

# How far into the future an event_time may be before we treat it as a
# broken clock rather than ordinary clock skew between machines.
MAX_CLOCK_SKEW_SECONDS = 60.0


@dataclass
class ValidationResult:
    """Outcome of validating one event."""

    is_valid: bool
    reasons: List[str]

    @property
    def primary_reason(self) -> Optional[str]:
        return self.reasons[0] if self.reasons else None


def _is_number(value: object) -> bool:
    # bool is a subclass of int in Python; True/False are not measurements.
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_event(event: Event) -> ValidationResult:
    """Validate one event against the envelope and payload schemas.

    Returns a :class:`ValidationResult`; ``reasons`` contains one
    machine-readable code per failed check, e.g. ``missing_field:amount``,
    ``out_of_range:temperature_c``, ``unknown_event_type``.
    """
    reasons: List[str] = []

    # --- envelope checks -------------------------------------------------
    if not event.event_id or not isinstance(event.event_id, str):
        reasons.append("missing_field:event_id")
    if event.event_type not in EVENT_TYPES:
        reasons.append("unknown_event_type")
        # Without a known type we cannot apply payload rules safely.
        return ValidationResult(is_valid=False, reasons=reasons)
    if not event.source_id or not isinstance(event.source_id, str):
        reasons.append("missing_field:source_id")
    if not _is_number(event.event_time) or not _is_number(event.ingest_time):
        reasons.append("wrong_type:event_time")
        return ValidationResult(is_valid=False, reasons=reasons)

    # --- temporal checks ---------------------------------------------------
    if event.event_time > event.ingest_time + MAX_CLOCK_SKEW_SECONDS:
        reasons.append("event_time_in_future")
    if event.ingest_time < event.event_time - MAX_CLOCK_SKEW_SECONDS:
        reasons.append("ingest_before_event")

    # --- payload checks ----------------------------------------------------
    payload: Dict = event.payload or {}
    for field_name in REQUIRED_PAYLOAD_FIELDS[event.event_type]:
        if field_name not in payload or payload[field_name] is None:
            reasons.append(f"missing_field:{field_name}")

    for field_name, (low, high) in RANGES.items():
        if field_name in payload:
            value = payload[field_name]
            if not _is_number(value):
                reasons.append(f"wrong_type:{field_name}")
            elif value < low or value > high:
                reasons.append(f"out_of_range:{field_name}")

    if event.event_type == "clickstream":
        action = payload.get("action")
        if action is not None and action not in CLICKSTREAM_ACTIONS:
            reasons.append("unknown_action")
        if action == "purchase" and "amount_gbp" not in payload:
            reasons.append("missing_field:amount_gbp")

    if event.event_type == "transaction":
        currency = payload.get("currency")
        if currency is not None and currency not in CURRENCIES:
            reasons.append("unknown_currency")

    return ValidationResult(is_valid=not reasons, reasons=reasons)


@dataclass
class QualityReport:
    """Running data-quality counters, as shown on the live dashboard."""

    received: int = 0
    valid: int = 0
    rejected: int = 0
    duplicates: int = 0
    late_dropped: int = 0

    @property
    def quality_score_pct(self) -> float:
        """Percentage of received events that were valid and usable."""
        if self.received == 0:
            return 100.0
        return round(100.0 * self.valid / self.received, 2)

    def as_dict(self) -> Dict:
        return {
            "received": self.received,
            "valid": self.valid,
            "rejected": self.rejected,
            "duplicates": self.duplicates,
            "late_dropped": self.late_dropped,
            "quality_score_pct": self.quality_score_pct,
        }
