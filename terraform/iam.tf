# Identity the Dataflow workers run as.
#
# The default would be the Compute Engine default service account, which has
# the broad Editor role on the whole project. A dedicated account gets only
# what the pipeline actually does, and most grants are on the single topic,
# subscription, bucket or dataset it touches, not on the whole project.
#
# google_*_iam_member is additive: it adds one member to one role and leaves
# every other grant alone. The *_iam_binding and *_iam_policy resources would
# replace existing grants and could lock other people out of the project.

resource "google_service_account" "dataflow_runner" {
  account_id   = "dataflow-runner"
  display_name = "Fraud detection Dataflow workers"

  depends_on = [google_project_service.enabled]
}

locals {
  runner_member = "serviceAccount:${google_service_account.dataflow_runner.email}"
}

# Project level: these roles can't be granted on a single resource.
resource "google_project_iam_member" "runner_project_roles" {
  for_each = toset([
    "roles/dataflow.worker",          # run as a Dataflow worker VM
    "roles/logging.logWriter",        # worker logs in Cloud Logging
    "roles/monitoring.metricWriter",  # job metrics in Cloud Monitoring
  ])

  project = var.project_id
  role    = each.value
  member  = local.runner_member
}

# Read transactions: only from this one subscription.
resource "google_pubsub_subscription_iam_member" "runner_subscriber" {
  for_each = toset([
    "roles/pubsub.subscriber", # pull and ack messages
    "roles/pubsub.viewer",     # Dataflow checks the subscription exists at startup
  ])

  subscription = google_pubsub_subscription.dataflow.name
  role         = each.value
  member       = local.runner_member
}

# Write malformed events: only to the dead-letter topic.
resource "google_pubsub_topic_iam_member" "runner_dlq_publisher" {
  topic  = google_pubsub_topic.dead_letter.name
  role   = "roles/pubsub.publisher"
  member = local.runner_member
}

# Staging and temp files: only this bucket.
resource "google_storage_bucket_iam_member" "runner_bucket" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = local.runner_member
}

# Insert rows: only into this dataset. Streaming inserts don't run BigQuery
# jobs, so roles/bigquery.jobUser isn't needed.
resource "google_bigquery_dataset_iam_member" "runner_bq" {
  dataset_id = google_bigquery_dataset.fraud.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.runner_member
}
