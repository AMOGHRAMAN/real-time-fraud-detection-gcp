variable "project_id" {
  description = "GCP project to deploy into"
  type        = string
}

variable "region" {
  description = "Region for Dataflow, GCS and BigQuery"
  type        = string
  default     = "asia-south1"
}

variable "bq_dataset" {
  description = "BigQuery dataset name"
  type        = string
  default     = "fraud_detection"
}

variable "bq_partition_expiration_days" {
  description = "Delete BigQuery partitions older than this many days (keeps storage cost near zero)"
  type        = number
  default     = 30
}

variable "github_repo" {
  description = "owner/repo allowed to deploy through GitHub Actions (Workload Identity Federation). Leave empty to skip."
  type        = string
  default     = ""
}

variable "alert_email" {
  description = "Email for Cloud Monitoring alerts. Leave empty to create the policies without notifications."
  type        = string
  default     = ""
}

variable "billing_account_id" {
  description = "Billing account id (XXXXXX-XXXXXX-XXXXXX) for a budget alert. Leave empty to skip."
  type        = string
  default     = ""
}

variable "monthly_budget_inr" {
  description = "Monthly budget in INR. Alerts at 50%, 90% and 100% of actual spend, and at 100% forecast."
  type        = number
  default     = 1000
}

variable "enable_cloud_sql" {
  description = "Create the Cloud SQL alert store for the dashboard. Off by default because an instance bills even when idle."
  type        = bool
  default     = false
}
