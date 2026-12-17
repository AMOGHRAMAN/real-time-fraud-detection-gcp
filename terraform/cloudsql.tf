# Optional PostgreSQL store for open HIGH/CRITICAL alerts, read by the dashboard.
# BigQuery holds the full history; this is the small, fast, frequently-read set.
#
# Off by default: unlike Pub/Sub, Dataflow and BigQuery, a Cloud SQL instance
# costs money every hour it exists, even with no traffic.
#
# Login is IAM database authentication: dataflow-runner signs in as itself
# through the Cloud SQL Python Connector. No database password is created by
# Terraform, so none ends up in the state file.

locals {
  enable_sql = var.enable_cloud_sql
}

resource "google_sql_database_instance" "alerts" {
  count = local.enable_sql ? 1 : 0

  name             = "fraud-alerts"
  database_version = "POSTGRES_15"
  region           = var.region

  # Personal project: allow `terraform destroy`. Would be true in production.
  deletion_protection = false

  settings {
    edition           = "ENTERPRISE"  # needed for the shared-core tier below
    tier              = "db-f1-micro" # smallest, cheapest shared-core machine
    availability_type = "ZONAL"       # no standby replica (halves the cost)
    disk_size         = 10
    disk_autoresize   = false

    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }

    # Public IP but NO authorized networks: nothing can connect directly. The
    # connector reaches it through the Cloud SQL Admin API with an IAM-checked,
    # TLS-encrypted tunnel. A production setup would use private IP in a VPC.
    ip_configuration {
      ipv4_enabled = true
    }

    backup_configuration {
      enabled = false # demo data only; turn on for anything real
    }
  }

  depends_on = [google_project_service.enabled]
}

resource "google_sql_database" "fraud" {
  count = local.enable_sql ? 1 : 0

  name     = "fraud"
  instance = google_sql_database_instance.alerts[0].name
}

# Database user for the service account. Postgres usernames for IAM service
# accounts drop the ".gserviceaccount.com" part.
resource "google_sql_user" "runner" {
  count = local.enable_sql ? 1 : 0

  name     = trimsuffix(google_service_account.dataflow_runner.email, ".gserviceaccount.com")
  instance = google_sql_database_instance.alerts[0].name
  type     = "CLOUD_IAM_SERVICE_ACCOUNT"
}

# cloudsql.client: open a connection through the connector.
# cloudsql.instanceUser: log in with IAM database authentication.
resource "google_project_iam_member" "runner_cloudsql" {
  for_each = local.enable_sql ? toset([
    "roles/cloudsql.client",
    "roles/cloudsql.instanceUser",
  ]) : toset([])

  project = var.project_id
  role    = each.value
  member  = local.runner_member
}
