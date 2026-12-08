"""Velocity rule: too many transactions from one customer in a short time.

Card-testing and account-takeover fraud often show up as a burst of payments.
A single transaction looks fine on its own, so this rule needs state across
events, which is exactly what event-time windows give us.

How it works:
  1. Sliding windows of VELOCITY_WINDOW_SECONDS, a new one every
     VELOCITY_PERIOD_SECONDS, so a burst is caught wherever it starts.
  2. Count transactions per customer in each window.
  3. Emit an alert when the count reaches VELOCITY_THRESHOLD.

Windows use EVENT time (when the payment happened), not processing time, so a
delayed message still lands in the right window. Events up to
ALLOWED_LATENESS_SECONDS late still update the count; with ACCUMULATING mode
the late firing re-emits the corrected total.

Because windows overlap, one burst can produce alerts in several windows, and
a window can fire again (pane_timing = LATE) when late events arrive or when it
closes. Treat (customer_id, window_start) as the alert key and take the highest
transaction_count; the dashboard and sql/analysis_queries.sql do exactly that.
See docs/design-decisions.md.
"""

from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.transforms import trigger, window
from apache_beam.utils.windowed_value import PaneInfoTiming

from pipeline import config


def key_by_customer(record):
    return (record["customer_id"], 1)


class BuildVelocityAlert(beam.DoFn):
    def __init__(self, threshold):
        super().__init__()
        self.threshold = threshold

    def process(self, customer_count, win=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        customer_id, count = customer_count
        if count < self.threshold:
            return
        yield {
            "customer_id": customer_id,
            "transaction_count": count,
            "window_start": win.start.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "window_end": win.end.to_utc_datetime().replace(tzinfo=timezone.utc).isoformat(),
            "rule": "velocity",
            "pane_timing": PaneInfoTiming.to_string(pane.timing),
            "detected_at": datetime.now(timezone.utc).isoformat(),
        }


class DetectVelocity(beam.PTransform):
    def __init__(
        self,
        window_seconds=config.VELOCITY_WINDOW_SECONDS,
        period_seconds=config.VELOCITY_PERIOD_SECONDS,
        threshold=config.VELOCITY_THRESHOLD,
        allowed_lateness_seconds=config.ALLOWED_LATENESS_SECONDS,
    ):
        super().__init__()
        self.window_seconds = window_seconds
        self.period_seconds = period_seconds
        self.threshold = threshold
        self.allowed_lateness_seconds = allowed_lateness_seconds

    def expand(self, transactions):
        return (
            transactions
            | "VelocityWindow" >> beam.WindowInto(
                window.SlidingWindows(size=self.window_seconds, period=self.period_seconds),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                allowed_lateness=self.allowed_lateness_seconds,
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
            )
            | "KeyByCustomer" >> beam.Map(key_by_customer)
            | "CountPerCustomer" >> beam.CombinePerKey(sum)
            | "KeepBursts" >> beam.ParDo(BuildVelocityAlert(self.threshold))
        )
