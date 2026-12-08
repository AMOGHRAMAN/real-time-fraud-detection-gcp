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
   ├─ rule-based scoring (amount, country)
   ├─ velocity check (sliding window per customer)
   └─ assign risk level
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

Each transaction gets a score, and the score maps to a risk level.

| Rule | Points |
|---|---|
| Amount over 1,000,000 | +70 |
| Amount over 500,000 | +50 |
| Amount over 100,000 | +20 |
| Country not IN, US or UK | +30 |
| Velocity: too many transactions from the same customer in a short sliding window *(new in this version)* | +40 |

| Score | Risk level |
|---|---|
| 80 and above | CRITICAL |
| 50 – 79 | HIGH |
| 30 – 49 | MEDIUM |
| below 30 | LOW |

The velocity rule is the reason for using Beam. A per-customer sliding window on **event time**, with
a watermark for late events, is hard to get right in a plain consumer loop. Dataflow handles it
natively.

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

Uses the Pub/Sub emulator and Beam's DirectRunner.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

gcloud beta emulators pubsub start --project=local-dev   # terminal 1
python generator/publish.py --local                       # terminal 2
python pipeline/main.py --runner=DirectRunner --local     # terminal 3
```

### On GCP

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars   # set your project id and region
terraform init && terraform apply

python pipeline/main.py --runner=DataflowRunner --project=<PROJECT_ID> --region=<REGION>
python generator/publish.py --project=<PROJECT_ID>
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
- [ ] Transaction generator publishing to Pub/Sub
- [ ] Beam pipeline: parse, validate, dead-letter topic
- [ ] Deduplication and rule-based scoring
- [ ] Velocity sliding-window rule
- [ ] BigQuery and Cloud SQL sinks
- [ ] Streamlit dashboard on the new sinks
- [ ] Cloud Monitoring alert policies
- [ ] GitHub Actions CI/CD
- [ ] Kafka vs GCP comparison results
