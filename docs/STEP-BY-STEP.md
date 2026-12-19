# E-Commerce REST API Ingestion & Parquet Lakehouse Landing: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Verify it works](#verify-it-works)
8. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
9. [Make it your own](#make-it-your-own)
10. [Troubleshooting](#troubleshooting)
11. [Clean up](#clean-up)
12. [Further reading](#further-reading)

## What you are building

Daily ingestion of paginated order APIs: retrying client, strict record validation with quarantine, and atomic, partitioned landing of Snappy Parquet in S3.

**The problem it solves.** A retailer needs raw orders extracted daily from a paginated REST API, validated against a strict model, converted to Parquet and landed under partitioned S3 paths without partial files or silent bad data.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Beginner-friendly |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+ |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (5 tests on the last run). Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/E-Commerce-REST-API-Ingestion-Parquet-Lakehouse-Landing.git
cd E-Commerce-REST-API-Ingestion-Parquet-Lakehouse-Landing
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `dags/orders_daily.py` | Airflow DAG (requires apache-airflow in the runtime, not in the unit-test environment). |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `ingest/__init__.py` | Package marker |
| `ingest/client.py` | Paginated API client with bounded exponential backoff. |
| `ingest/landing.py` | Partitioned S3 keys and (optional) Parquet writing. |
| `ingest/validate.py` | Order validation. |
| `requirements-dev.txt` | Python dependencies |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (5 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
5 passed, 1 warning in 0.05s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. An Airflow DAG (daily) calls the API client, which authenticates with a token, follows...

**What and why.** An Airflow DAG (daily) calls the API client, which authenticates with a token, follows pagination until `has_more` is false and retries 429/5xx with backoff.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 2. Each record is validated; failures go to a quarantine list with reasons rather than...

**What and why.** Each record is validated; failures go to a quarantine list with reasons rather than failing the run.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 3. Valid rows are written to a local staging file, then uploaded atomically to...

**What and why.** Valid rows are written to a local staging file, then uploaded atomically to `year=/month=/day=` prefixes keyed by the logical execution date, so re-runs overwrite the same partition instead of duplicating.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `dags/orders_daily.py`, `ingest/client.py`, `ingest/landing.py`, `ingest/validate.py`

`dags/orders_daily.py` explained: Airflow DAG (requires apache-airflow in the runtime, not in the unit-test environment).

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `run` | def | `(ds, **_)` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `run` (line 8)
  - **Takes** `ds`
  - **Calls** `print`, `fetch_all`, `json`, `partition_key`, `fromisoformat`
  - **Returns** `(r.status_code, r.json() if r.ok else {})`

<details>
<summary><code>dags/orders_daily.py</code> (24 lines) &mdash; click to read the full file</summary>

```python
"""Airflow DAG (requires apache-airflow in the runtime, not in the unit-test environment)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def run(ds, **_):
    from ingest.client import fetch_all
    from ingest.landing import partition_key
    from ingest.validate import split
    import datetime as dt
    import requests

    def get(url, params):
        r = requests.get(url, params=params, timeout=10)
        return r.status_code, (r.json() if r.ok else {})

    good, bad = split(fetch_all(get, "https://api.example.com/orders"))
    print(f"valid={len(good)} quarantined={len(bad)} key={partition_key('raw/orders', dt.date.fromisoformat(ds))}")


with DAG("orders_daily", start_date=datetime(2026, 1, 1), schedule="0 0 * * *", catchup=False) as dag:
    PythonOperator(task_id="extract_and_land", python_callable=run)
```

</details>

`ingest/client.py` explained: Paginated API client with bounded exponential backoff. `get` is injected: get(url, params) -> (status, json).

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `IngestError` | class | `(RuntimeError)` | see source |
| `fetch_all` | def | `(get, url: str, limit: int=100, max_attempts: int=4, sleep=lambda s: None) -> list[dict]` | Raises: `IngestError(f'gave up on page {page} after {max_attempts} attempts')`; `IngestError(f'non-retryable status {status}')` |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `fetch_all` (line 11)
  - **Takes** `get`, `url` (`str`), `limit` (`int`), `max_attempts` (`int`), `sleep`
  - **Decides on** `True`; `not body.get('has_more')`; `status == 200`; `status not in RETRYABLE`
  - **Calls** `extend`, `sleep`, `IngestError`
  - **Returns** `records`
  - **Raises** `IngestError(f'gave up on page {page} after {max_attempts} attempts')`; `IngestError(f'non-retryable status {status}')`

<details>
<summary><code>ingest/client.py</code> (26 lines) &mdash; click to read the full file</summary>

```python
"""Paginated API client with bounded exponential backoff. `get` is injected: get(url, params) -> (status, json)."""
from __future__ import annotations

RETRYABLE = {429, 500, 502, 503, 504}


class IngestError(RuntimeError):
    pass


def fetch_all(get, url: str, limit: int = 100, max_attempts: int = 4, sleep=lambda s: None) -> list[dict]:
    records, page = [], 1
    while True:
        for attempt in range(max_attempts):
            status, body = get(url, {"page": page, "limit": limit})
            if status == 200:
                break
            if status not in RETRYABLE:
                raise IngestError(f"non-retryable status {status}")
            sleep(2 ** attempt)
        else:
            raise IngestError(f"gave up on page {page} after {max_attempts} attempts")
        records.extend(body["orders"])
        if not body.get("has_more"):
            return records
        page += 1
```

</details>

`ingest/landing.py` explained: Partitioned S3 keys and (optional) Parquet writing.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `partition_key` | def | `(prefix: str, run_date: dt.date, name: str='orders.parquet') -> str` | see source |
| `write_parquet` | def | `(rows: list[dict], path: str) -> None` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `partition_key` (line 7)
  - **Takes** `prefix` (`str`), `run_date` (`dt.date`), `name` (`str`)
  - **Returns** `f'{prefix}/year={run_date.year}/month={run_date.month:02d}/day={run_da`
- `write_parquet` (line 11)
  - **Takes** `rows` (`list[dict]`), `path` (`str`)
  - **Calls** `write_table`, `from_pylist`

<details>
<summary><code>ingest/landing.py</code> (15 lines) &mdash; click to read the full file</summary>

```python
"""Partitioned S3 keys and (optional) Parquet writing."""
from __future__ import annotations

import datetime as dt


def partition_key(prefix: str, run_date: dt.date, name: str = "orders.parquet") -> str:
    return f"{prefix}/year={run_date.year}/month={run_date.month:02d}/day={run_date.day:02d}/{name}"


def write_parquet(rows: list[dict], path: str) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.Table.from_pylist(rows), path, compression="snappy")
```

</details>

`ingest/validate.py` explained: Order validation.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `validate` | def | `(rec: dict) -> list[str]` | see source |
| `split` | def | `(records: list[dict])` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `validate` (line 7)
  - **Takes** `rec` (`dict`)
  - **Decides on** `not errs and rec['total'] < 0`; `not errs and len(rec['currency']) != 3`
  - **Returns** `errs`
- `split` (line 17)
  - **Takes** `records` (`list[dict]`)
  - **Calls** `validate`
  - **Returns** `(good, bad)`

<details>
<summary><code>ingest/validate.py</code> (22 lines) &mdash; click to read the full file</summary>

```python
"""Order validation."""
from __future__ import annotations

REQUIRED = {"order_id": str, "customer_id": str, "total": (int, float), "currency": str}


def validate(rec: dict) -> list[str]:
    errs = [f"missing {k}" for k in REQUIRED if k not in rec]
    errs += [f"bad type for {k}" for k, t in REQUIRED.items() if k in rec and (not isinstance(rec[k], t) or isinstance(rec[k], bool))]
    if not errs and rec["total"] < 0:
        errs.append("negative total")
    if not errs and len(rec["currency"]) != 3:
        errs.append("currency must be a 3-letter code")
    return errs


def split(records: list[dict]):
    good, bad = [], []
    for r in records:
        e = validate(r)
        (bad if e else good).append({"record": r, "errors": e} if e else r)
    return good, bad
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_pagination_stops_at_end_of_feed` | Pagination stops at end of feed. |
| `tests/test_core.py` | `test_retries_transient_errors_then_succeeds` | Retries transient errors then succeeds. |
| `tests/test_core.py` | `test_gives_up_and_rejects_non_retryable` | Gives up and rejects non retryable. |
| `tests/test_core.py` | `test_validation_quarantine` | Validation quarantine. |
| `tests/test_core.py` | `test_partition_key_is_deterministic` | Partition key is deterministic. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers pagination, retry behaviour, validation/quarantine and partition keys; Parquet writing is exercised when PyArrow is installed.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (18 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Transient 502/429 | Retry with exponential backoff, capped attempts |
| Partial files | Write to staging, upload once, key derived from execution date so retries are idempotent |
| Malformed records | Quarantined with reasons; run summary reports counts |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |

## Clean up

Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Airflow documentation](https://airflow.apache.org/docs/)
- [pytest documentation](https://docs.pytest.org/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

