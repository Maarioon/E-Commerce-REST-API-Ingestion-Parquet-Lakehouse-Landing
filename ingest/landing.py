"""Partitioned S3 keys and (optional) Parquet writing."""
from __future__ import annotations

import datetime as dt


def partition_key(prefix: str, run_date: dt.date, name: str = "orders.parquet") -> str:
    return f"{prefix}/year={run_date.year}/month={run_date.month:02d}/day={run_date.day:02d}/{name}"


def write_parquet(rows: list[dict], path: str) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.Table.from_pylist(rows), path, compression="snappy")
