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
