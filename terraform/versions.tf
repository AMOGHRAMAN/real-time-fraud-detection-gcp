terraform {
  required_version = ">= 1.5"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # State is kept locally for this personal project (and ignored by .gitignore).
  # For a team setup, move it to a GCS bucket so state is shared and locked:
  # backend "gcs" {
  #   bucket = "<your-state-bucket>"
  #   prefix = "fraud-detection"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region

  # The budget API bills quota to a project. When Terraform runs with your own
  # user login (gcloud auth application-default login), it needs to be told
  # which project that is.
  user_project_override = true
  billing_project       = var.project_id
}
