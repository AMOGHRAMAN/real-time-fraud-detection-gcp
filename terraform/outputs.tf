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

output "github_workload_identity_provider" {
  description = "Use as workload_identity_provider in google-github-actions/auth"
  value       = one(google_iam_workload_identity_pool_provider.github[*].name)
}

output "github_deployer_service_account" {
  description = "Use as service_account in google-github-actions/auth"
  value       = one(google_service_account.github_deployer[*].email)
}

output "cloudsql_instance" {
  description = "Pass to the pipeline as --cloudsql_instance (only if enable_cloud_sql = true)"
  value       = one(google_sql_database_instance.alerts[*].connection_name)
}

output "cloudsql_user" {
  description = "Pass to the pipeline as --cloudsql_user"
  value       = one(google_sql_user.runner[*].name)
}
