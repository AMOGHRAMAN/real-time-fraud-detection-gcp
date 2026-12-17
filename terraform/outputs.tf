# Values to copy into .env (see .env.example). Print them with `terraform output`.

output "pubsub_topic" {
  value = google_pubsub_topic.transactions.name
}

output "pubsub_subscription" {
  value = google_pubsub_subscription.dataflow.id
}

output "dlq_topic" {
  value = google_pubsub_topic.dead_letter.id
}

output "bq_dataset" {
  value = google_bigquery_dataset.fraud.dataset_id
}

output "dataflow_bucket" {
  value = google_storage_bucket.dataflow.name
}

output "dataflow_service_account" {
  description = "Pass to the pipeline as --service_account_email"
  value       = google_service_account.dataflow_runner.email
}
