"""Drop duplicate transactions.

Pub/Sub guarantees at-least-once delivery, and publishers retry on timeouts, so
the same transaction_id can show up more than once. If we score it twice, the
same customer gets two alerts for one payment.

Approach: put events into short fixed windows, group by transaction_id, and
keep one copy per id. It works the same on the DirectRunner and on Dataflow.
The trade-off is a small delay (the window length) and that duplicates arriving
in *different* windows are not caught. See docs/design-decisions.md.
"""

import apache_beam as beam
from apache_beam.transforms import window

from pipeline import config


def key_by_transaction_id(record):
    return (record["transaction_id"], record)


def keep_first(records):
    """Combine function: given all copies of one transaction, keep one."""
    for record in records:
        return record
    return None


def drop_key(keyed_record):
    return keyed_record[1]


class DeduplicateTransactions(beam.PTransform):
    def __init__(self, window_seconds=config.DEDUPE_WINDOW_SECONDS):
        super().__init__()
        self.window_seconds = window_seconds

    def expand(self, transactions):
        return (
            transactions
            | "DedupeWindow" >> beam.WindowInto(window.FixedWindows(self.window_seconds))
            | "KeyById" >> beam.Map(key_by_transaction_id)
            | "KeepOnePerId" >> beam.CombinePerKey(keep_first)
            | "DropKey" >> beam.Map(drop_key)
        )
