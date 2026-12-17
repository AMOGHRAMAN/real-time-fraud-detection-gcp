# Alerts for the things that actually go wrong with a streaming pipeline:
# it falls behind, it dies, or it starts rejecting a lot of input.

resource "google_monitoring_notification_channel" "email" {
  count = var.alert_email != "" ? 1 : 0

  display_name = "Fraud pipeline alerts"
  type         = "email"
  labels = {
    email_address = var.alert_email
  }

  depends_on = [google_project_service.enabled]
}

locals {
  notification_channels = google_monitoring_notification_channel.email[*].id
}

# 1. Falling behind: the oldest unread message in the subscription is getting
#    old. Either the job is down or it can't keep up with the input rate.
resource "google_monitoring_alert_policy" "pubsub_backlog" {
  display_name          = "Fraud pipeline: Pub/Sub backlog older than 5 min"
  combiner              = "OR"
  notification_channels = local.notification_channels

  conditions {
    display_name = "oldest_unacked_message_age > 300s"
    condition_threshold {
      filter          = "metric.type=\"pubsub.googleapis.com/subscription/oldest_unacked_message_age\" AND resource.type=\"pubsub_subscription\" AND resource.label.subscription_id=\"${google_pubsub_subscription.dataflow.name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 300
      duration        = "300s" # must stay high for 5 min, so one slow minute doesn't page

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  alert_strategy {
    auto_close = "1800s"
  }

  documentation {
    content = "Messages are waiting longer than 5 minutes. Check the Dataflow job is running and look at its autoscaling and worker logs."
  }

  depends_on = [google_project_service.enabled]
}

# 2. Stale results: the job's watermark is far behind real time, so windows
#    (and velocity alerts) are firing late even if messages are being read.
resource "google_monitoring_alert_policy" "dataflow_watermark" {
  display_name          = "Fraud pipeline: Dataflow watermark lag over 10 min"
  combiner              = "OR"
  notification_channels = local.notification_channels

  conditions {
    display_name = "data_watermark_age > 600s"
    condition_threshold {
      filter          = "metric.type=\"dataflow.googleapis.com/job/data_watermark_age\" AND resource.type=\"dataflow_job\""
      comparison      = "COMPARISON_GT"
      threshold_value = 600
      duration        = "300s"

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  alert_strategy {
    auto_close = "1800s"
  }

  documentation {
    content = "Event-time processing is more than 10 minutes behind. Usually a hot key, a slow sink, or too few workers."
  }

  depends_on = [google_project_service.enabled]
}

# 3. The job died.
resource "google_monitoring_alert_policy" "dataflow_failed" {
  display_name          = "Fraud pipeline: Dataflow job failed"
  combiner              = "OR"
  notification_channels = local.notification_channels

  conditions {
    display_name = "job/is_failed > 0"
    condition_threshold {
      filter          = "metric.type=\"dataflow.googleapis.com/job/is_failed\" AND resource.type=\"dataflow_job\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s" # page straight away

      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  alert_strategy {
    auto_close = "1800s"
  }

  documentation {
    content = "The Dataflow job is in a failed state. Check the job's error logs, fix, and redeploy. Pub/Sub keeps unread messages for 1 day."
  }

  depends_on = [google_project_service.enabled]
}

# 4. Bad input spike: lots of events going to the dead-letter topic usually
#    means an upstream schema change, not random noise.
resource "google_monitoring_alert_policy" "dead_letter_spike" {
  display_name          = "Fraud pipeline: dead-letter spike"
  combiner              = "OR"
  notification_channels = local.notification_channels

  conditions {
    display_name = "> 50 dead-letter messages in 5 min"
    condition_threshold {
      filter          = "metric.type=\"pubsub.googleapis.com/topic/send_message_operation_count\" AND resource.type=\"pubsub_topic\" AND resource.label.topic_id=\"${google_pubsub_topic.dead_letter.name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 50
      duration        = "0s"

      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }

  alert_strategy {
    auto_close = "1800s"
  }

  documentation {
    content = "Many events are failing validation. Query the dead_letter table in BigQuery and group by error to see what changed."
  }

  depends_on = [google_project_service.enabled]
}
