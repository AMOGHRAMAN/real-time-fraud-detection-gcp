"""Synthetic transaction generator.

Produces the same kind of data as the Kafka version's producer, plus the messy
cases a real stream has, so every part of the pipeline gets exercised:

  * normal transactions
  * bad records (missing fields, invalid amount)   -> dead-letter path
  * duplicates (same transaction_id sent twice)     -> dedupe step
  * bursts (one customer, many payments quickly)    -> velocity rule
  * late events (event_time in the past)            -> allowed lateness

Two modes:
  python -m generator.publish --project <PROJECT> --topic transactions   # publish to Pub/Sub
  python -m generator.publish --to_file data/local/transactions.jsonl --count 2000   # local file
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

COUNTRIES = ["IN", "US", "UK", "NG", "BR", "CN", "RU", "ZA"]

BAD_RECORD_RATE = 0.05
DUPLICATE_RATE = 0.03
BURST_RATE = 0.01
LATE_EVENT_RATE = 0.02


def iso(moment):
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def make_transaction(event_time, customer_id=None):
    if customer_id is None:
        customer_id = "CUST" + str(random.randint(100, 999))
    return {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": customer_id,
        "amount": random.randint(1000, 1500000),
        "country": random.choice(COUNTRIES),
        "event_time": iso(event_time),
    }


def make_bad_record(event_time):
    record = make_transaction(event_time)
    problem = random.choice(["missing_country", "negative_amount", "text_amount", "not_json"])
    if problem == "missing_country":
        del record["country"]
    elif problem == "negative_amount":
        record["amount"] = -500
    elif problem == "text_amount":
        record["amount"] = "five hundred"
    else:
        return "this is not json {"
    return record


def generate_batch(now):
    """Return a list of payloads (dicts or raw strings) for one tick."""
    roll = random.random()

    if roll < BAD_RECORD_RATE:
        return [make_bad_record(now)]

    if roll < BAD_RECORD_RATE + BURST_RATE:
        customer_id = "CUST" + str(random.randint(100, 999))
        burst = []
        for i in range(random.randint(5, 8)):
            burst.append(make_transaction(now + timedelta(seconds=i * 2), customer_id))
        return burst

    if roll < BAD_RECORD_RATE + BURST_RATE + LATE_EVENT_RATE:
        return [make_transaction(now - timedelta(seconds=random.randint(30, 90)))]

    txn = make_transaction(now)
    if random.random() < DUPLICATE_RATE:
        return [txn, dict(txn)]
    return [txn]


def to_bytes(payload):
    if isinstance(payload, str):
        return payload.encode("utf-8")
    return json.dumps(payload).encode("utf-8")


def event_time_of(payload, fallback):
    if isinstance(payload, dict) and "event_time" in payload:
        return payload["event_time"]
    return iso(fallback)


def write_file(path, count, seed):
    random.seed(seed)
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)

    clock = datetime(2026, 12, 9, 10, 0, 0, tzinfo=timezone.utc)
    written = 0
    with open(path, "w", encoding="utf-8") as out:
        while written < count:
            for payload in generate_batch(clock):
                out.write(to_bytes(payload).decode("utf-8") + "\n")
                written += 1
            clock = clock + timedelta(milliseconds=200)
    print("Wrote", written, "events to", path)


def publish(project, topic, rate_per_second, max_messages):
    from google.cloud import pubsub_v1

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project, topic)
    sleep_seconds = 1.0 / rate_per_second
    sent = 0

    print("Publishing to", topic_path, "- Ctrl+C to stop")
    try:
        while max_messages == 0 or sent < max_messages:
            now = datetime.now(timezone.utc)
            for payload in generate_batch(now):
                # event_time also goes in a message attribute: Dataflow reads it
                # as the element timestamp (timestamp_attribute="event_time").
                future = publisher.publish(
                    topic_path,
                    to_bytes(payload),
                    event_time=event_time_of(payload, now),
                )
                future.result(timeout=30)
                sent += 1
            time.sleep(sleep_seconds)
    except KeyboardInterrupt:
        pass
    print("Published", sent, "messages")


def main():
    parser = argparse.ArgumentParser(description="Synthetic transaction generator")
    parser.add_argument("--project", help="GCP project id")
    parser.add_argument("--topic", default="transactions", help="Pub/Sub topic name")
    parser.add_argument("--rate", type=float, default=5.0, help="Ticks per second when publishing")
    parser.add_argument("--max_messages", type=int, default=0, help="Stop after N messages (0 = run forever)")
    parser.add_argument("--to_file", help="Write a JSONL file instead of publishing (local mode)")
    parser.add_argument("--count", type=int, default=2000, help="Events to write in file mode")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for repeatable files")
    args = parser.parse_args()

    if args.to_file:
        write_file(args.to_file, args.count, args.seed)
    elif args.project:
        publish(args.project, args.topic, args.rate, args.max_messages)
    else:
        parser.error("use --to_file for local mode or --project to publish to Pub/Sub")


if __name__ == "__main__":
    main()
