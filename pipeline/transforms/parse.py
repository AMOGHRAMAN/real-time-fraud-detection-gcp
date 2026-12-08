"""Parse raw Pub/Sub messages and send anything malformed to a dead-letter output.

A bad message should never crash the streaming job, and it should never be
silently dropped either. Every failure is wrapped with the original payload and
the reason, so it can be inspected and replayed later.
"""

import json
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam import pvalue
from apache_beam.utils.timestamp import Timestamp

from pipeline import config

DEAD_LETTER_TAG = "dead_letter"


def parse_event_time(value):
    """Turn an ISO-8601 string like '2026-12-09T10:15:30Z' into a UTC datetime."""
    text = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def validate(record):
    """Return an error message if the record is invalid, otherwise None."""
    if not isinstance(record, dict):
        return "payload is not a JSON object"

    for field in config.REQUIRED_FIELDS:
        if field not in record or record[field] in (None, ""):
            return "missing field: " + field

    amount = record["amount"]
    if isinstance(amount, bool) or not isinstance(amount, (int, float)):
        return "amount is not a number"
    if amount <= 0:
        return "amount must be positive"

    try:
        parse_event_time(str(record["event_time"]))
    except ValueError:
        return "event_time is not a valid ISO-8601 timestamp"

    return None


def make_dead_letter(raw_payload, error):
    return {
        "raw_payload": raw_payload,
        "error": error,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }


class ParseAndValidate(beam.DoFn):
    """Bytes in -> clean dict out (main output), or a dead-letter dict (side output)."""

    def process(self, message):
        if isinstance(message, bytes):
            raw = message.decode("utf-8", errors="replace")
        else:
            raw = str(message)

        try:
            record = json.loads(raw)
        except json.JSONDecodeError:
            yield pvalue.TaggedOutput(DEAD_LETTER_TAG, make_dead_letter(raw, "invalid JSON"))
            return

        error = validate(record)
        if error is not None:
            yield pvalue.TaggedOutput(DEAD_LETTER_TAG, make_dead_letter(raw, error))
            return

        clean = {
            "transaction_id": str(record["transaction_id"]),
            "customer_id": str(record["customer_id"]),
            "amount": float(record["amount"]),
            "country": str(record["country"]).upper(),
            "event_time": parse_event_time(str(record["event_time"])).isoformat(),
        }
        yield clean


class AddEventTimestamp(beam.DoFn):
    """Stamp each element with its own event_time.

    Only needed when reading from files (local mode). When reading from
    Pub/Sub, the job uses the message's `event_time` attribute instead,
    so Beam already has the right timestamp.
    """

    def process(self, record):
        event_time = parse_event_time(record["event_time"])
        yield beam.window.TimestampedValue(record, Timestamp.from_utc_datetime(event_time))
