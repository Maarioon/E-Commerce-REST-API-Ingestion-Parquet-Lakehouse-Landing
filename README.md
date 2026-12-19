# E-Commerce REST API Ingestion & Parquet Lakehouse Landing

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

Daily ingestion of paginated order APIs: retrying client, strict record validation with quarantine, and atomic, partitioned landing of Snappy Parquet in S3.

![Architecture](docs/architecture.svg)

## Problem

A retailer needs raw orders extracted daily from a paginated REST API, validated against a strict model, converted to Parquet and landed under partitioned S3 paths without partial files or silent bad data.

## Architecture

- An Airflow DAG (daily) calls the API client, which authenticates with a token, follows pagination until `has_more` is false and retries 429/5xx with backoff.
- Each record is validated; failures go to a quarantine list with reasons rather than failing the run.
- Valid rows are written to a local staging file, then uploaded atomically to `year=/month=/day=` prefixes keyed by the logical execution date, so re-runs overwrite the same partition instead of duplicating.

| Component | Role |
|---|---|
| `ingest/client.py` | Paginated client with bounded retries and backoff (HTTP layer injected) |
| `ingest/validate.py` | Order model validation and quarantine split |
| `ingest/landing.py` | Partition key builder and Parquet writer (PyArrow, optional) |
| `dags/orders_daily.py` | Airflow DAG |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Transient 502/429 | Retry with exponential backoff, capped attempts |
| Partial files | Write to staging, upload once, key derived from execution date so retries are idempotent |
| Malformed records | Quarantined with reasons; run summary reports counts |

## Getting started

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/E-Commerce-REST-API-Ingestion-Parquet-Lakehouse-Landing.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers pagination, retry behaviour, validation/quarantine and partition keys; Parquet writing is exercised when PyArrow is installed.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `dags/orders_daily.py` | Airflow DAG (requires apache-airflow in the runtime, not in the unit-test environment). |
| `docs/architecture.md` | Documentation |
| `ingest/client.py` | Paginated API client with bounded exponential backoff. |
| `ingest/landing.py` | Partitioned S3 keys and (optional) Parquet writing. |
| `ingest/validate.py` | Order validation. |
| `requirements-dev.txt` | Python dependencies |
| `tests/test_core.py` | Unit tests (5 test functions) |

## License

MIT
