# Real-Time Fraud Detection on GCP

My fraud detection pipeline, rebuilt on Google Cloud.

I first built this with self-managed Kafka, Python consumers and PostgreSQL running in Docker
([original Kafka version](https://github.com/AMOGHRAMAN/real-time-fraud-detection-pipeline)).
This version moves the same idea onto GCP's managed services. I wanted to see what changes when
you stop running the infrastructure yourself, and what you have to think about instead:
event-time windows, deduplication, IAM, cost and monitoring.

> **Status:** work in progress. The checklist at the bottom shows what's done.

---

## Architecture

```
 Transaction generator (Python)
            │
            ▼
   Pub/Sub topic: transactions
            │
            ▼
 Dataflow (Apache Beam, Python streaming job)
   ├─ parse + validate ──────────────► Pub/Sub dead-letter topic (bad events)
   ├─ deduplicate by transaction_id
   ├─ rule-based scoring (amount, country) → risk level
   └─ velocity check (sliding window per customer) → velocity alerts
            │
     ┌──────┴────────┐
     ▼               ▼
  BigQuery        Cloud SQL (PostgreSQL)
  all scored      open alerts for the
  transactions    dashboard
     │
     ▼
 Streamlit dashboard + Cloud Monitoring alerts
```

Everything in GCP is created with **Terraform**, and **GitHub Actions** runs the tests and deploys
the Dataflow job.

---

## How the fraud scoring works

**1. Rule-based score (every transaction).** Each transaction gets a score, and the score maps
to a risk level.

| Rule | Points |
|---|---|
| Amount over 1,000,000 | +70 |
| Amount over 500,000 | +50 |
| Amount over 100,000 | +20 |
| Country not IN, US or UK | +30 |

| Score | Risk level |
|---|---|
| 80 and above | CRITICAL |
| 50 – 79 | HIGH |
| 30 – 49 | MEDIUM |
| below 30 | LOW |

**2. Velocity rule (new in this version).** A customer who makes **5 or more transactions inside
any 60-second window** gets a separate velocity alert, even if each payment looks harmless on its
own. Windows slide every 10 seconds, so a burst is caught wherever it starts.

The velocity rule is the reason for using Beam. A per-customer sliding window on **event time**,
with a watermark and allowed lateness for delayed events, is hard to get right in a plain consumer
loop. Beam handles it natively. All thresholds live in [`pipeline/config.py`](pipeline/config.py).

---

## Tech stack

| Layer | Service |
|---|---|
| Ingestion | Pub/Sub |
| Stream processing | Dataflow (Apache Beam, Python) |
| Analytics storage | BigQuery (partitioned by day, clustered by customer and risk level) |
| Alert storage | Cloud SQL for PostgreSQL |
| Bad events | Pub/Sub dead-letter topic |
| Infrastructure | Terraform |
| CI/CD | GitHub Actions |
| Monitoring | Cloud Monitoring + Cloud Logging |
| Dashboard | Streamlit |
| Language | Python 3.12 |

---

## Project structure

```
real-time-fraud-detection-gcp/
├── generator/          # synthetic transaction publisher
├── pipeline/           # Beam / Dataflow streaming job
│   ├── transforms/     # parse, dedupe, scoring, velocity window
│   └── main.py
├── dashboard/          # Streamlit app
├── sql/                # BigQuery and Cloud SQL schemas, analysis queries
├── terraform/          # all GCP infrastructure
├── tests/              # unit tests for transforms
├── .github/workflows/  # CI/CD
└── docs/               # architecture notes and design decisions
```

---

## Running it

### Locally, without a GCP bill

Generates a file of synthetic events (including bad records, duplicates, bursts and late events)
and runs the same pipeline on it with Beam's local runner.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

python -m generator.publish --to_file data/local/transactions.jsonl --count 2000
python -m pipeline.main --input_file data/local/transactions.jsonl --output_dir data/local/output
pytest
```

Results land in `data/local/output/` as `scored_transactions`, `velocity_alerts` and
`dead_letter` JSONL files.

### On GCP

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # set your project id and region
terraform init && terraform apply

python -m pipeline.main --runner DataflowRunner --streaming \
  --project <PROJECT_ID> --region <REGION> \
  --subscription projects/<PROJECT_ID>/subscriptions/transactions-dataflow \
  --dlq_topic projects/<PROJECT_ID>/topics/transactions-dead-letter \
  --bq_dataset fraud_detection \
  --temp_location gs://<PROJECT_ID>-dataflow/temp \
  --staging_location gs://<PROJECT_ID>-dataflow/staging \
  --service_account_email dataflow-runner@<PROJECT_ID>.iam.gserviceaccount.com \
  --setup_file ./setup.py

python -m generator.publish --project <PROJECT_ID> --topic transactions
streamlit run dashboard/app.py
```

**Cost note:** a streaming Dataflow job bills for as long as it runs. Drain it when you're done,
and run `terraform destroy` when you're not using the project. I keep a budget alert on the
project for this reason.

---

## Design decisions

Full notes are in [`docs/`](docs/). The short version:

- **Pub/Sub instead of Kafka:** no brokers or partitions to manage. The trade-off is less
  control over ordering and retention.
- **Dataflow instead of a Python consumer:** event-time windowing, watermarks and autoscaling
  come built in, so the velocity rule becomes a few lines instead of hand-written state handling.
- **BigQuery and Cloud SQL both:** BigQuery for history and analysis, Cloud SQL for the small,
  frequently updated set of open alerts the dashboard reads.
- **Dead-letter topic:** malformed events are kept for inspection instead of crashing the job
  or being silently dropped.

---

## Kafka version vs GCP version

| | Kafka version | GCP version |
|---|---|---|
| Messaging | Self-managed Kafka in Docker | Pub/Sub |
| Processing | Python consumer | Dataflow (Beam) |
| Storage | PostgreSQL | BigQuery + Cloud SQL |
| Windowing | Not supported | Event-time sliding windows |
| Infrastructure | Docker Compose | Terraform |
| Ops effort | I run everything | Managed, but IAM and cost need attention |

*I'll add findings on latency, cost and ops effort here once both versions have run on the same
load.*

---

## Progress

- [ ] Terraform: Pub/Sub, BigQuery, Cloud SQL, service accounts and IAM
- [x] Transaction generator (file mode tested; Pub/Sub mode to test on GCP)
- [x] Beam pipeline: parse, validate, dead-letter output
- [x] Deduplication and rule-based scoring
- [x] Velocity sliding-window rule
- [x] Unit tests for parsing, scoring, dedupe and velocity
- [ ] Pipeline running on Dataflow with BigQuery, dead-letter topic and Cloud SQL sinks
- [ ] Streamlit dashboard on the new sinks
- [ ] Cloud Monitoring alert policies
- [ ] GitHub Actions CI/CD
- [ ] Kafka vs GCP comparison results
