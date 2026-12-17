# APIs this project needs. Turning them on through Terraform means a fresh
# project works with a single `terraform apply`, with no clicking in the console.
locals {
  services = [
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "compute.googleapis.com", # Dataflow workers are Compute Engine VMs
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",                  # service accounts
    "iamcredentials.googleapis.com",       # short-lived tokens for GitHub Actions
    "sts.googleapis.com",                  # exchanges the GitHub OIDC token
    "cloudresourcemanager.googleapis.com", # project-level IAM bindings
    "monitoring.googleapis.com",           # alert policies
    "logging.googleapis.com",
    "billingbudgets.googleapis.com",       # budget alert
    "sqladmin.googleapis.com",             # optional Cloud SQL
  ]
}

resource "google_project_service" "enabled" {
  for_each = toset(local.services)

  project = var.project_id
  service = each.value

  # Don't switch the API off on `terraform destroy`; other things in the
  # project may still use it.
  disable_on_destroy = false
}
