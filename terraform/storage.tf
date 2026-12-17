# Bucket Dataflow uses for staging the job's code and for temp files.
resource "google_storage_bucket" "dataflow" {
  name     = "${var.project_id}-dataflow"
  location = var.region

  uniform_bucket_level_access = true       # IAM only, no per-object ACLs
  public_access_prevention    = "enforced" # can never be made public by mistake

  # Personal project: let `terraform destroy` remove the bucket even if it
  # still has files. Would be false in a real environment.
  force_destroy = true

  # Temp files are useless after a job finishes, so clean them up.
  lifecycle_rule {
    condition {
      age            = 7
      matches_prefix = ["temp/"]
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.enabled]
}
