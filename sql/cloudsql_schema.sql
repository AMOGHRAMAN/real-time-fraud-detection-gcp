-- Table for the optional Cloud SQL alert store.
--
-- Terraform creates the instance, database and IAM user, but not tables.
-- Run this once after `terraform apply` with enable_cloud_sql = true:
--
--   gcloud sql users set-password postgres --instance=fraud-alerts --prompt-for-password
--   gcloud sql connect fraud-alerts --user=postgres --database=fraud
--   \i sql/cloudsql_schema.sql
--
-- Replace YOUR_PROJECT_ID in the GRANT at the bottom first.

CREATE TABLE IF NOT EXISTS fraud_alerts (
    transaction_id TEXT PRIMARY KEY,          -- ON CONFLICT DO NOTHING relies on this
    customer_id    TEXT        NOT NULL,
    amount         NUMERIC(14, 2) NOT NULL,
    country        CHAR(2)     NOT NULL,
    fraud_score    INTEGER     NOT NULL,
    risk_level     TEXT        NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    inserted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    status         TEXT        NOT NULL DEFAULT 'OPEN'  -- for the dashboard: OPEN / REVIEWED
);

-- The dashboard lists the newest open alerts first.
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_open
    ON fraud_alerts (status, event_time DESC);

-- The pipeline only inserts; it never reads, updates or deletes.
GRANT INSERT ON fraud_alerts TO "dataflow-runner@YOUR_PROJECT_ID.iam";
