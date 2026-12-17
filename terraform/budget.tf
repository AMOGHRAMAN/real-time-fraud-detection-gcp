# Budget alert for the project. A budget only NOTIFIES; it does not stop
# spending. The real cost control is draining the Dataflow job and running
# `terraform destroy` when the project isn't in use.
#
# Needs Billing Account Administrator (or Billing Account Costs Manager) on the
# billing account. The currency must match the billing account's currency.

data "google_project" "this" {}

resource "google_billing_budget" "project" {
  count = var.billing_account_id != "" ? 1 : 0

  billing_account = var.billing_account_id
  display_name    = "fraud-detection-gcp monthly budget"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = "INR"
      units         = tostring(var.monthly_budget_inr)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }
  # Warn early if the month is on track to go over, before it actually does.
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  all_updates_rule {
    # Billing admins get the email by default; also send to the alert channel.
    monitoring_notification_channels = local.notification_channels
    disable_default_iam_recipients   = false
  }

  depends_on = [google_project_service.enabled]
}
