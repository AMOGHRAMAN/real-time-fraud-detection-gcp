"""Tests for the windowed steps (dedupe and velocity) using Beam's TestPipeline."""

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.window import GlobalWindows, TimestampedValue

from pipeline.transforms.dedupe import DeduplicateTransactions
from pipeline.transforms.velocity import DetectVelocity

BASE = 1_765_274_400  # 2025-12-09T10:00:00Z as epoch seconds; any fixed value works


def txn(txn_id, customer, offset_seconds):
    record = {
        "transaction_id": txn_id,
        "customer_id": customer,
        "amount": 1000.0,
        "country": "IN",
        "event_time": "unused-in-these-tests",
    }
    return TimestampedValue(record, BASE + offset_seconds)


def get_id(record):
    return record["transaction_id"]


def get_customer(alert):
    return alert["customer_id"]


def test_duplicates_in_same_window_are_dropped():
    with TestPipeline() as p:
        events = p | beam.Create([
            txn("a", "C1", 1),
            txn("a", "C1", 2),  # duplicate of "a"
            txn("b", "C1", 3),
        ])
        ids = events | DeduplicateTransactions(window_seconds=10) | beam.Map(get_id)
        assert_that(ids, equal_to(["a", "b"]))


def test_burst_triggers_velocity_alert():
    burst = []
    for i in range(5):
        burst.append(txn("burst-" + str(i), "FAST", i * 2))  # 5 payments in 8 seconds
    with TestPipeline() as p:
        events = p | beam.Create(burst + [txn("slow-1", "SLOW", 0), txn("slow-2", "SLOW", 50)])
        customers = (
            events
            | DetectVelocity(window_seconds=60, period_seconds=10, threshold=5)
            | beam.Map(get_customer)
            | beam.WindowInto(GlobalWindows())
            | beam.Distinct()
        )
        assert_that(customers, equal_to(["FAST"]))


def test_spread_out_payments_do_not_alert():
    spread = []
    for i in range(5):
        spread.append(txn("spread-" + str(i), "CALM", i * 40))  # 5 payments over 160 seconds
    with TestPipeline() as p:
        alerts = p | beam.Create(spread) | DetectVelocity(window_seconds=60, period_seconds=10, threshold=5)
        assert_that(alerts, equal_to([]))
