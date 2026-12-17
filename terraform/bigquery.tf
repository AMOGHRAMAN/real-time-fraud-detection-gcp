# Tables are created here, not by the pipeline (it uses CREATE_NEVER), so the
# schema, partitioning and clustering live in one reviewed place.

locals {
  partition_expiration_ms = var.bq_partition_expiration_days * 24 * 60 * 60 * 1000
}

resource "google_bigquery_dataset" "fraud" {
  dataset_id  = var.bq_dataset
  location    = var.region
  description = "Output of the real-time fraud detection pipeline"

  # Personal project: allow `terraform destroy` to drop the dataset with its tables.
  delete_contents_on_destroy = true

  depends_on = [google_project_service.enabled]
}

# Every transaction after dedupe, with its score.
# Partitioned by day on event_time so queries like "last 7 days" scan only
# those days. Clustered by risk_level then customer_id because most queries
# filter on HIGH/CRITICAL or look up one customer.
resource "google_bigquery_table" "scored_transactions" {
  dataset_id          = google_bigquery_dataset.fraud.dataset_id
  table_id            = "scored_transactions"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "event_time"
    expiration_ms = local.partition_expiration_ms
  }

  clustering = ["risk_level", "customer_id"]

  schema = jsonencode([
    { name = "transaction_id", type = "STRING", mode = "REQUIRED" },
    { name = "customer_id", type = "STRING", mode = "REQUIRED" },
    { name = "amount", type = "FLOAT64", mode = "REQUIRED" },
    { name = "country", type = "STRING", mode = "REQUIRED" },
    { name = "event_time", type = "TIMESTAMP", mode = "REQUIRED", description = "When the payment happened" },
    { name = "fraud_score", type = "INT64", mode = "REQUIRED" },
    { name = "risk_level", type = "STRING", mode = "REQUIRED", description = "LOW, MEDIUM, HIGH or CRITICAL" },
    { name = "reasons", type = "STRING", mode = "REPEATED", description = "Rules that added points" },
    { name = "processed_at", type = "TIMESTAMP", mode = "REQUIRED", description = "When the pipeline scored it" },
  ])
}

# Bursts found by the sliding-window rule. Overlapping windows and late
# firings mean one burst can produce several rows: take the max
# transaction_count per (customer_id, window_start).
resource "google_bigquery_table" "velocity_alerts" {
  dataset_id          = google_bigquery_dataset.fraud.dataset_id
  table_id            = "velocity_alerts"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "window_start"
    expiration_ms = local.partition_expiration_ms
  }

  clustering = ["customer_id"]

  schema = jsonencode([
    { name = "customer_id", type = "STRING", mode = "REQUIRED" },
    { name = "transaction_count", type = "INT64", mode = "REQUIRED" },
    { name = "window_start", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "window_end", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "rule", type = "STRING", mode = "REQUIRED" },
    { name = "pane_timing", type = "STRING", mode = "NULLABLE", description = "ON_TIME, LATE, etc." },
    { name = "detected_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}

# Malformed events, kept for inspection instead of crashing the job.
resource "google_bigquery_table" "dead_letter" {
  dataset_id          = google_bigquery_dataset.fraud.dataset_id
  table_id            = "dead_letter"
  deletion_protection = false

  time_partitioning {
    type          = "DAY"
    field         = "failed_at"
    expiration_ms = local.partition_expiration_ms
  }

  schema = jsonencode([
    { name = "raw_payload", type = "STRING", mode = "NULLABLE", description = "Original message, cut to 10,000 chars" },
    { name = "error", type = "STRING", mode = "REQUIRED" },
    { name = "failed_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}
