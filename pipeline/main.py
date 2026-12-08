"""Entry point for the fraud detection pipeline.

Two modes:

  Local (no GCP needed):
    python -m pipeline.main --input_file data/local/transactions.jsonl \
        --output_dir data/local/output

  Streaming on Dataflow:
    python -m pipeline.main --runner DataflowRunner --project <PROJECT> \
        --region <REGION> --subscription projects/<PROJECT>/subscriptions/transactions-dataflow \
        --dlq_topic projects/<PROJECT>/topics/transactions-dead-letter \
        --bq_dataset fraud_detection --temp_location gs://<BUCKET>/temp \
        --staging_location gs://<BUCKET>/staging \
        --service_account_email dataflow-runner@<PROJECT>.iam.gserviceaccount.com \
        --setup_file ./setup.py --streaming

Flow:
  read -> parse/validate (bad -> dead letter) -> dedupe -> score  -> BigQuery (+ Cloud SQL alerts)
                                                       \\-> velocity windows -> BigQuery
"""

import argparse
import logging
import os

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from pipeline.transforms.dedupe import DeduplicateTransactions
from pipeline.transforms.parse import (
    DEAD_LETTER_TAG,
    AddEventTimestamp,
    ParseAndValidate,
)
from pipeline.transforms.scoring import ScoreTransactions, is_alert
from pipeline.transforms.sinks import (
    WriteAlertsToCloudSQL,
    to_dead_letter_row,
    to_json_bytes,
    to_json_line,
)
from pipeline.transforms.velocity import DetectVelocity


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Real-time fraud detection pipeline")

    # Local mode
    parser.add_argument("--input_file", help="Local JSONL file of transactions (local mode)")
    parser.add_argument("--output_dir", default="data/local/output", help="Where local mode writes results")

    # GCP mode
    parser.add_argument("--subscription", help="Pub/Sub subscription path to read from")
    parser.add_argument("--dlq_topic", help="Pub/Sub topic path for dead-letter messages")
    parser.add_argument("--bq_dataset", help="BigQuery dataset name, e.g. fraud_detection")

    # Optional Cloud SQL sink
    parser.add_argument("--cloudsql_instance", help="project:region:instance (optional)")
    parser.add_argument("--cloudsql_db", default="fraud")
    parser.add_argument("--cloudsql_user", help="IAM database user, e.g. sa-name@project.iam")

    return parser.parse_known_args(argv)


def build_pipeline(pipeline, args, project=None):
    local_mode = args.input_file is not None

    # ---------- Read ----------
    if local_mode:
        raw = pipeline | "ReadFile" >> beam.io.ReadFromText(args.input_file)
    else:
        # timestamp_attribute: Beam uses the publisher's event_time attribute as
        # the element timestamp, so windows are based on when the payment
        # happened, not when Dataflow happened to read it.
        raw = pipeline | "ReadPubSub" >> beam.io.ReadFromPubSub(
            subscription=args.subscription,
            timestamp_attribute="event_time",
        )

    # ---------- Parse and validate ----------
    parsed = raw | "ParseAndValidate" >> beam.ParDo(ParseAndValidate()).with_outputs(
        DEAD_LETTER_TAG, main="valid"
    )
    valid = parsed.valid
    dead_letters = parsed[DEAD_LETTER_TAG]

    if local_mode:
        valid = valid | "AddEventTimestamp" >> beam.ParDo(AddEventTimestamp())

    # ---------- Dedupe, score, velocity ----------
    unique = valid | "Deduplicate" >> DeduplicateTransactions()
    scored = unique | "Score" >> ScoreTransactions()
    alerts = scored | "OnlyAlerts" >> beam.Filter(is_alert)
    velocity_alerts = unique | "Velocity" >> DetectVelocity()

    # ---------- Write ----------
    if local_mode:
        out = args.output_dir
        scored | "WriteScoredLocal" >> beam.Map(to_json_line) | "SaveScored" >> beam.io.WriteToText(
            os.path.join(out, "scored_transactions"), file_name_suffix=".jsonl"
        )
        velocity_alerts | "WriteVelocityLocal" >> beam.Map(to_json_line) | "SaveVelocity" >> beam.io.WriteToText(
            os.path.join(out, "velocity_alerts"), file_name_suffix=".jsonl"
        )
        dead_letters | "WriteDLQLocal" >> beam.Map(to_json_line) | "SaveDLQ" >> beam.io.WriteToText(
            os.path.join(out, "dead_letter"), file_name_suffix=".jsonl"
        )
        return

    table_prefix = project + ":" + args.bq_dataset + "."
    bq_common = {
        "create_disposition": beam.io.BigQueryDisposition.CREATE_NEVER,
        "write_disposition": beam.io.BigQueryDisposition.WRITE_APPEND,
        "method": beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
    }

    scored | "ScoredToBQ" >> beam.io.WriteToBigQuery(table_prefix + "scored_transactions", **bq_common)
    velocity_alerts | "VelocityToBQ" >> beam.io.WriteToBigQuery(table_prefix + "velocity_alerts", **bq_common)
    (
        dead_letters
        | "DLQRows" >> beam.Map(to_dead_letter_row)
        | "DLQToBQ" >> beam.io.WriteToBigQuery(table_prefix + "dead_letter", **bq_common)
    )

    if args.dlq_topic:
        (
            dead_letters
            | "DLQToBytes" >> beam.Map(to_json_bytes)
            | "DLQToPubSub" >> beam.io.WriteToPubSub(args.dlq_topic)
        )

    if args.cloudsql_instance:
        alerts | "AlertsToCloudSQL" >> beam.ParDo(
            WriteAlertsToCloudSQL(args.cloudsql_instance, args.cloudsql_db, args.cloudsql_user)
        )


def run(argv=None):
    args, beam_args = parse_args(argv)
    options = PipelineOptions(beam_args, save_main_session=False)

    if args.input_file is None:
        if not args.subscription or not args.bq_dataset:
            raise SystemExit("GCP mode needs --subscription and --bq_dataset (or use --input_file for local mode)")
        options.view_as(StandardOptions).streaming = True

    project = options.get_all_options().get("project")

    with beam.Pipeline(options=options) as pipeline:
        build_pipeline(pipeline, args, project)


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
