"""Unit tests for the streaming pipeline simulation.

Run from the project root:

    python -m pytest tests/ -v
    # or, with no dependencies:
    python -m unittest discover -s tests -v

The tests pin down the four behaviours that define a correct real-time
pipeline: windowed aggregation, validation with a dead-letter queue,
exactly-once deduplication, and watermark-based late-event handling.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from data_quality import validate_event  # noqa: E402
from event_producer import Event, SimulatedEventProducer  # noqa: E402
from stream_processor import StreamProcessor  # noqa: E402

BASE_TIME = 1_700_000_040.0  # fixed epoch, aligned to a 60s window boundary


def iot_event(event_id, event_time, temperature=20.0, humidity=50.0,
              vibration=2.0, source_id="sensor-001"):
    return Event(
        event_id=event_id,
        event_type="iot_sensor",
        source_id=source_id,
        event_time=event_time,
        ingest_time=event_time,
        payload={
            "temperature_c": temperature,
            "humidity_pct": humidity,
            "vibration_mm_s": vibration,
        },
    )


def transaction_event(event_id, event_time, amount=100.0):
    return Event(
        event_id=event_id,
        event_type="transaction",
        source_id="terminal-01",
        event_time=event_time,
        ingest_time=event_time,
        payload={
            "amount": amount,
            "currency": "GBP",
            "merchant_category": "retail",
            "card_present": True,
        },
    )


class TestWindowedAggregation(unittest.TestCase):
    def test_events_aggregate_into_tumbling_windows(self):
        processor = StreamProcessor(window_seconds=60)
        # Three events in the first minute, one in the next.
        processor.process(iot_event("a", BASE_TIME + 5, temperature=20.0))
        processor.process(iot_event("b", BASE_TIME + 25, temperature=22.0))
        processor.process(iot_event("c", BASE_TIME + 55, temperature=24.0))
        processor.process(iot_event("d", BASE_TIME + 65, temperature=30.0))

        rows = processor.window_results()
        self.assertEqual(len(rows), 2)
        first, second = rows
        self.assertEqual(first["count"], 3)
        self.assertEqual(first["avg_temperature_c"], 22.0)
        self.assertEqual(second["count"], 1)
        self.assertEqual(second["avg_temperature_c"], 30.0)

    def test_aggregates_are_separated_by_event_type(self):
        processor = StreamProcessor(window_seconds=60)
        processor.process(iot_event("a", BASE_TIME + 5))
        processor.process(transaction_event("t1", BASE_TIME + 10, amount=50.0))
        processor.process(transaction_event("t2", BASE_TIME + 20, amount=70.0))

        rows = {(r["window_start"], r["event_type"]): r
                for r in processor.window_results()}
        self.assertEqual(len(rows), 2)
        txn = [r for r in rows.values() if r["event_type"] == "transaction"][0]
        self.assertEqual(txn["count"], 2)
        self.assertEqual(txn["transaction_total"], 120.0)


class TestValidationAndDeadLetterQueue(unittest.TestCase):
    def test_out_of_range_event_goes_to_dlq_not_aggregates(self):
        processor = StreamProcessor()
        disposition = processor.process(
            iot_event("bad", BASE_TIME, temperature=999.0)
        )
        self.assertEqual(disposition, "rejected")
        self.assertEqual(processor.window_results(), [])
        self.assertEqual(len(processor.dead_letter_queue), 1)
        self.assertIn(
            "out_of_range:temperature_c",
            processor.dead_letter_queue[0].reasons,
        )
        self.assertEqual(processor.quality.rejected, 1)
        self.assertEqual(processor.quality.valid, 0)

    def test_missing_field_and_negative_amount_are_rejected(self):
        missing = transaction_event("m", BASE_TIME)
        del missing.payload["amount"]
        self.assertFalse(validate_event(missing).is_valid)

        negative = transaction_event("n", BASE_TIME, amount=-5.0)
        result = validate_event(negative)
        self.assertFalse(result.is_valid)
        self.assertIn("out_of_range:amount", result.reasons)

    def test_unknown_event_type_is_rejected(self):
        event = Event(
            event_id="x",
            event_type="carrier_pigeon",
            source_id="coop-1",
            event_time=BASE_TIME,
            ingest_time=BASE_TIME,
            payload={},
        )
        result = validate_event(event)
        self.assertFalse(result.is_valid)
        self.assertIn("unknown_event_type", result.reasons)


class TestDeduplication(unittest.TestCase):
    def test_duplicate_event_id_is_counted_exactly_once(self):
        processor = StreamProcessor(window_seconds=60)
        event = transaction_event("dup-1", BASE_TIME + 5, amount=80.0)
        self.assertEqual(processor.process(event), "accepted")
        # At-least-once redelivery of the identical event:
        self.assertEqual(processor.process(event), "duplicate")
        self.assertEqual(processor.process(event), "duplicate")

        rows = processor.window_results()
        self.assertEqual(rows[0]["count"], 1)
        self.assertEqual(rows[0]["transaction_total"], 80.0)
        self.assertEqual(processor.quality.duplicates, 2)


class TestLateEventsAndWatermark(unittest.TestCase):
    def test_event_within_allowed_lateness_updates_its_window(self):
        processor = StreamProcessor(
            window_seconds=60, allowed_lateness_seconds=120
        )
        processor.process(iot_event("now", BASE_TIME + 300))
        # 90 seconds behind the newest event: within the 120s allowance.
        disposition = processor.process(iot_event("late-ok", BASE_TIME + 210))
        self.assertEqual(disposition, "accepted")

    def test_event_beyond_watermark_is_late_dropped(self):
        processor = StreamProcessor(
            window_seconds=60, allowed_lateness_seconds=120
        )
        processor.process(iot_event("now", BASE_TIME + 600))
        # 500 seconds behind: beyond the watermark, must not reopen windows.
        disposition = processor.process(iot_event("too-late", BASE_TIME + 100))
        self.assertEqual(disposition, "late_dropped")
        self.assertEqual(processor.quality.late_dropped, 1)
        total_counted = sum(r["count"] for r in processor.window_results())
        self.assertEqual(total_counted, 1)

    def test_finalised_windows_are_behind_watermark(self):
        processor = StreamProcessor(
            window_seconds=60, allowed_lateness_seconds=60
        )
        processor.process(iot_event("a", BASE_TIME + 10))
        processor.process(iot_event("b", BASE_TIME + 400))
        finalised = processor.finalised_windows()
        self.assertEqual(len(finalised), 1)
        self.assertLessEqual(finalised[0]["window_end"], processor.watermark)


class TestEndToEndSimulation(unittest.TestCase):
    def test_simulated_stream_dispositions_add_up(self):
        producer = SimulatedEventProducer(seed=7)
        processor = StreamProcessor()
        counts = processor.process_many(
            producer.stream(5_000, start_time=BASE_TIME)
        )
        self.assertEqual(sum(counts.values()), 5_000)
        # With default corruption/duplicate/late rates, every disposition
        # category should be exercised and most events accepted.
        self.assertGreater(counts.get("accepted", 0), 4_000)
        self.assertGreater(counts.get("rejected", 0), 0)
        self.assertGreater(counts.get("duplicate", 0), 0)
        summary = processor.summary()
        self.assertGreater(summary["quality_score_pct"], 85.0)
        self.assertEqual(
            summary["dead_letter_queue_size"], summary["rejected"]
        )


if __name__ == "__main__":
    unittest.main()
