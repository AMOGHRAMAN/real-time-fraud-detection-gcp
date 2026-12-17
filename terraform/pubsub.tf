# Incoming card transactions. The generator publishes here.
resource "google_pubsub_topic" "transactions" {
  name = "transactions"

  # Keep messages for 1 day so a stopped job can catch up when it restarts.
  message_retention_duration = "86400s"

  depends_on = [google_project_service.enabled]
}

# The Dataflow job reads from this subscription. Dataflow acks a message only
# after it has been durably checkpointed, so nothing is lost if a worker dies.
resource "google_pubsub_subscription" "dataflow" {
  name  = "transactions-dataflow"
  topic = google_pubsub_topic.transactions.id

  ack_deadline_seconds       = 60
  message_retention_duration = "86400s"

  # Never let an idle subscription be deleted automatically.
  expiration_policy {
    ttl = ""
  }
}

# Malformed events that the pipeline couldn't parse, with the reason attached.
# They also land in the BigQuery dead_letter table; the topic exists so another
# service could pick them up and replay them after a fix.
resource "google_pubsub_topic" "dead_letter" {
  name                       = "transactions-dead-letter"
  message_retention_duration = "604800s" # 7 days

  depends_on = [google_project_service.enabled]
}

# A pull subscription on the dead-letter topic so the messages can be read with
# `gcloud pubsub subscriptions pull`. Without a subscription, Pub/Sub would not
# keep them for anyone.
resource "google_pubsub_subscription" "dead_letter_inspect" {
  name  = "transactions-dead-letter-inspect"
  topic = google_pubsub_topic.dead_letter.id

  ack_deadline_seconds       = 60
  message_retention_duration = "604800s"

  expiration_policy {
    ttl = ""
  }
}
