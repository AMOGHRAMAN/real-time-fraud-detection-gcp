"""Output helpers: BigQuery row formats and the optional Cloud SQL alert writer."""

import json

import apache_beam as beam

# ---------- BigQuery ----------
# Tables are created by Terraform (terraform/bigquery.tf), so the pipeline uses
# CREATE_NEVER. The schema lives in one place and the job can't create a table
# with the wrong partitioning by accident.

def to_dead_letter_row(dead_letter):
    return {
        "raw_payload": dead_letter["raw_payload"][:10000],
        "error": dead_letter["error"],
        "failed_at": dead_letter["failed_at"],
    }


def to_json_bytes(record):
    """For publishing dead letters back to a Pub/Sub topic."""
    return json.dumps(record).encode("utf-8")


def to_json_line(record):
    """For local mode: one JSON object per line."""
    return json.dumps(record, sort_keys=True)


# ---------- Cloud SQL (optional) ----------

class WriteAlertsToCloudSQL(beam.DoFn):
    """Insert HIGH/CRITICAL alerts into Cloud SQL for the dashboard.

    Uses the Cloud SQL Python Connector with IAM database authentication: the
    Dataflow service account logs in as itself, so there is no password to
    store and no IP allow-list to manage.

    The connection is opened once per worker in setup() and reused, not opened
    per element. ON CONFLICT DO NOTHING makes the write idempotent, so a retried
    bundle can't create duplicate alert rows.
    """

    INSERT_SQL = (
        "INSERT INTO fraud_alerts "
        "(transaction_id, customer_id, amount, country, fraud_score, risk_level, event_time) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (transaction_id) DO NOTHING"
    )

    def __init__(self, instance_connection_name, database, user):
        super().__init__()
        self.instance_connection_name = instance_connection_name
        self.database = database
        self.user = user
        self.connector = None
        self.connection = None

    def setup(self):
        # Imported here so local runs and tests don't need the connector installed.
        from google.cloud.sql.connector import Connector

        self.connector = Connector()
        self.connection = self.connector.connect(
            self.instance_connection_name,
            "pg8000",
            user=self.user,
            db=self.database,
            enable_iam_auth=True,
        )
        self.connection.autocommit = True

    def process(self, alert):
        cursor = self.connection.cursor()
        try:
            cursor.execute(
                self.INSERT_SQL,
                (
                    alert["transaction_id"],
                    alert["customer_id"],
                    alert["amount"],
                    alert["country"],
                    alert["fraud_score"],
                    alert["risk_level"],
                    alert["event_time"],
                ),
            )
        finally:
            cursor.close()

    def teardown(self):
        if self.connection is not None:
            self.connection.close()
        if self.connector is not None:
            self.connector.close()
