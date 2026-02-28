# Bridge Ops Automation (Real Data)

Production-style automation project for property operations using real NYC housing datasets.

## What this project does

- Ingests real public housing operations data (NYC Open Data CSV/API).
- Builds curated analytics models for work orders, invoices, complaints, and SLA tracking.
- Runs automation rules for:
  - invoice exceptions (Finance)
  - SLA breaches (Property/Construction)
  - complaint triage (cross-functional)
- Sends live actions to free tools:
  - Redmine (work queue)
  - SuiteCRM (CRM cases)
  - Node-RED (event routing)
- Generates a lightweight dashboard for business KPIs.

## Stack used

- Python, SQLAlchemy, pandas
- SQLite/PostgreSQL
- Redmine API
- SuiteCRM API
- Node-RED
- Docker Compose

## Data used

Real public datasets from NYC Open Data, including:
- work-order charges
- invoices
- dwelling registrations
- housing complaints
- 311 service requests

Source: https://data.cityofnewyork.us

## Run locally

```bash
cd bridge_ops_automation_demo
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Download real dataset files:

```bash
./download_real_data.sh 50000
```

Start connectors:

```bash
docker compose -f deploy/docker-compose.connectors.yml up -d redmine-db redmine suitecrm-db suitecrm
docker compose up -d nodered
```

Bootstrap live connector credentials:

```bash
./deploy/bootstrap_local_live_env.sh
./deploy/bootstrap_redmine_local_env.sh
```

Run strict live pipeline:

```bash
PYTHONPATH=src python -m bridge_ops_automation_demo.run_pipeline \
  --source local --stack free --local-max-files 5000 \
  --dq-strict true --require-live-connectors true --crm-action-limit 1
```

One-command run:

```bash
./run_live_strict_redmine.sh 5000
```

## Local URLs

- Redmine: http://localhost:8082
- SuiteCRM: http://localhost:8081
- Node-RED: http://localhost:1880
- Dashboard: outputs/dashboard/index.html
