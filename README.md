# E-Commerce REST API Ingestion & Parquet Lakehouse Landing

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

```bash
pip install -r requirements-dev.txt && python -m pytest
```

## How to prove it works

- `pytest` covers pagination, retry behaviour, validation/quarantine and partition keys; Parquet writing is exercised when PyArrow is installed.

## Layout

```
src dirs   ingest
other       dags
tests/      unit tests
```

## License

MIT
