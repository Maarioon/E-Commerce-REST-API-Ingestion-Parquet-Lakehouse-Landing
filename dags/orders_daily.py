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
