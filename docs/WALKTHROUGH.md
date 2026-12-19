# Hands-on walkthrough: pull orders from a REST API into a partitioned Parquet landing zone

The most common data engineering job: call someone's API every day, page through all the results, survive the API having a bad moment, reject garbage, and store the good data in a layout that is cheap to query later. This project implements that as four small tested pieces: a **paginating client with retries** (`ingest/client.py`), a **validator** (`ingest/validate.py`), a **landing writer** with date partitions (`ingest/landing.py`) and an **Airflow DAG** that runs them daily (`dags/orders_daily.py`).

Time: about 75 minutes. Python 3.11+ for the local part. Airflow is optional (the DAG is provided but not run by the tests); `pyarrow` is needed only if you actually write Parquet.

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/E-Commerce-REST-API-Ingestion-Parquet-Lakehouse-Landing.git
cd E-Commerce-REST-API-Ingestion-Parquet-Lakehouse-Landing
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. A client that survives a flaky API (`ingest/client.py`)

`fetch_all(get, url, limit=100, max_attempts=4, sleep=...)` loops over pages (`?page=N&limit=100`) until the response says `has_more` is false, and returns every order. The HTTP call `get(url, params) -> (status, body)` is **injected**, which is why it is testable with no network. Rules:

- status 200: take the page's `orders` and continue,
- **retryable** statuses (`429, 500, 502, 503, 504`): wait `2^attempt` seconds (1, 2, 4, 8...) and try the same page again, up to `max_attempts`,
- **any other status** (404, 401...): raise `IngestError("non-retryable status ...")` immediately, because retrying a wrong URL or bad credentials only wastes time.

Real runs with a fake `get`:

```text
two pages (2 orders, then 1)                     -> [{'i': 1}, {'i': 2}, {'i': 3}]
503, then 429, then 200                           -> [{'i': 1}], waits recorded [1, 2]
404                                               -> IngestError: non-retryable status 404
always 500 (4 attempts)                           -> IngestError: gave up on page 1 after 4 attempts, waits [1, 2, 4, 8]
```

Two honest notes. The `sleep` default does nothing, so **in production you must pass `time.sleep`** (the DAG's `run` function does not currently, so add `sleep=time.sleep` when you adapt it). And the code also sleeps after the final failed attempt (the recorded `[1, 2, 4, 8]` has four waits for four attempts) which wastes eight seconds before giving up; trimming it is exercise 2. Add random jitter in real systems so many clients do not retry in lockstep.

## Step 3. Validate every record (`ingest/validate.py`)

Required: `order_id` (string), `customer_id` (string), `total` (number), `currency` (string). `validate(record)` returns a list of problems, then `split(records)` separates good from bad and keeps the reasons for the bad ones. Real outputs:

```text
valid order                         -> []
{"order_id": "o"} only              -> ['missing customer_id', 'missing total', 'missing currency']
total is the string "5"             -> ['bad type for total']
total is -1                         -> ['negative total']
currency "US"                       -> ['currency must be a 3-letter code']
split([good, negative-total])       -> ([good], [{'record': {...}, 'errors': ['negative total']}])
```

Bad records are **not thrown away**: they come back with their errors so they can be written to a quarantine location and investigated. (The Data-Quality-Quarantine project in this series builds that further.)

## Step 4. Land it in partitioned Parquet (`ingest/landing.py`)

`partition_key(prefix, run_date)` makes a Hive-style key; `write_parquet(rows, path)` writes with `pyarrow` and Snappy compression. Real output:

```text
partition_key("raw/orders", date(2026, 3, 5)) -> raw/orders/year=2026/month=03/day=05/orders.parquet
```

Why this layout: Athena, Spark and Glue treat `year=/month=/day=` folders as **partitions**, so a query for one day reads one folder instead of the whole history. Why Parquet: it is columnar and compressed, so queries read only the columns they need and storage is a fraction of JSON.

To write a real file locally: `pip install pyarrow`, then `write_parquet(good, "orders.parquet")`, and read it back with `pyarrow.parquet.read_table`.

## Step 5. Schedule it (`dags/orders_daily.py`)

The DAG `orders_daily` runs at midnight (`0 0 * * *`), `catchup=False`, with one `PythonOperator` task `extract_and_land` that fetches, splits, and prints the counts and the target key for the run date (`ds`). It does not yet upload to S3: the print is the stub. To finish it:

1. Write `good` to a temp Parquet file with `write_parquet`.
2. Upload to `s3://<bucket>/<partition_key(...)>` with `boto3` or the `S3Hook`.
3. Write `bad` to `quarantine/orders/dt=<ds>/errors.json`.
4. Make the task **idempotent**: the key is derived from the run date, so a re-run overwrites the same file instead of duplicating data.
5. Use an Airflow Connection or Variable for the API URL and token, never hard-code them (the sample URL `https://api.example.com/orders` is a placeholder).

Run Airflow locally with `pip install apache-airflow` (see Airflow's docs for the constraint file) or the Docker image, copy `dags/orders_daily.py` into the DAGs folder, and trigger it.

## Exercises

1. Make the client resume from a **checkpoint** (store the last page fetched) so a failure on page 90 of 100 does not restart from 1.
2. Do not sleep after the last attempt; add jitter.
3. Support cursor pagination (`next_cursor`) as well as page numbers.
4. Add a `schema_version` column to the Parquet output.
5. Use `updated_since` to fetch only changed orders (incremental load) instead of everything.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Pipeline gives up quickly during an outage | Sleep not wired in, or few attempts | Pass `sleep=time.sleep`; raise `max_attempts` |
| Duplicate rows after a re-run | Non-idempotent keys | Keep the date-based key; overwrite, do not append |
| `ModuleNotFoundError: pyarrow` | Only needed for writing Parquet | `pip install pyarrow` |
| Query reads everything | Partitions not registered | Run `MSCK REPAIR TABLE` or use partition projection in Athena |
