# real-time-fraud-detection-gcp
My fraud detection pipeline rebuilt on Google Cloud. Card transactions stream in through Pub/Sub, a Dataflow (Apache Beam) job checks them for suspicious patterns like rapid repeat purchases, and flagged results land in BigQuery for analysis. Infra is managed with Terraform and deployed through GitHub Actions.
