# Lets GitHub Actions deploy the pipeline without a service-account JSON key.
#
# How it works: GitHub gives each workflow run a short-lived OIDC token that
# says which repo and branch it came from. GCP checks that token against the
# provider below and, if the condition matches, hands back a GCP access token
# that lasts about an hour. No secret is stored in GitHub, so there is nothing
# to leak or rotate.
#
# Everything here is skipped unless var.github_repo is set.

locals {
  enable_wif = var.github_repo != ""
}

resource "google_iam_workload_identity_pool" "github" {
  count = local.enable_wif ? 1 : 0

  # Note: a deleted pool id stays reserved for 30 days, so after a
  # `terraform destroy` pick a new id if you apply again within that time.
  workload_identity_pool_id = "github-actions"
  display_name              = "GitHub Actions"

  depends_on = [google_project_service.enabled]
}

resource "google_iam_workload_identity_pool_provider" "github" {
  count = local.enable_wif ? 1 : 0

  workload_identity_pool_id          = google_iam_workload_identity_pool.github[0].workload_identity_pool_id
  workload_identity_pool_provider_id = "github-oidc"
  display_name                       = "GitHub OIDC"

  # Copy claims from GitHub's token into attributes GCP can check.
  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.repository" = "assertion.repository"
    "attribute.ref"        = "assertion.ref"
  }

  # Without a condition, ANY GitHub repo could get a token from this pool.
  # Only this repo's main branch may deploy; pull requests just run tests and
  # never need GCP access.
  attribute_condition = "assertion.repository == \"${var.github_repo}\" && assertion.ref == \"refs/heads/main\""

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

# The identity GitHub Actions becomes after the token exchange.
resource "google_service_account" "github_deployer" {
  count = local.enable_wif ? 1 : 0

  account_id   = "github-deployer"
  display_name = "GitHub Actions deployer"
}

# Only tokens from this repo may act as the deployer.
resource "google_service_account_iam_member" "github_can_impersonate" {
  count = local.enable_wif ? 1 : 0

  service_account_id = google_service_account.github_deployer[0].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github[0].name}/attribute.repository/${var.github_repo}"
}

# What the deployer can do: launch Dataflow jobs and upload the job's code.
# It can't change infrastructure. Terraform is run by me, not by CI, so CI
# never needs admin rights on the project.
resource "google_project_iam_member" "deployer_project_roles" {
  for_each = local.enable_wif ? toset([
    "roles/dataflow.developer", # submit, update and drain jobs
    "roles/compute.viewer",     # read zones and machine types when submitting
  ]) : toset([])

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.github_deployer[0].email}"
}

# Launching a job that runs as dataflow-runner requires permission to "act as"
# that account. Granted on that one account only, not project-wide, so the
# deployer can't use any other service account.
resource "google_service_account_iam_member" "deployer_acts_as_runner" {
  count = local.enable_wif ? 1 : 0

  service_account_id = google_service_account.dataflow_runner.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.github_deployer[0].email}"
}

resource "google_storage_bucket_iam_member" "deployer_bucket" {
  count = local.enable_wif ? 1 : 0

  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.github_deployer[0].email}"
}
