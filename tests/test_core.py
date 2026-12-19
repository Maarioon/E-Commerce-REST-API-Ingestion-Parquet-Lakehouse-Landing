import datetime as dt

import pytest

from ingest.client import IngestError, fetch_all
from ingest.landing import partition_key
from ingest.validate import split


def pages(*responses):
    it = iter(responses)
    return lambda url, params: next(it)


def test_pagination_stops_at_end_of_feed():
    get = pages((200, {"orders": [{"i": 1}], "has_more": True}), (200, {"orders": [{"i": 2}], "has_more": False}))
    assert fetch_all(get, "u") == [{"i": 1}, {"i": 2}]


def test_retries_transient_errors_then_succeeds():
    sleeps = []
    get = pages((502, {}), (429, {}), (200, {"orders": [{"i": 1}], "has_more": False}))
    assert fetch_all(get, "u", sleep=sleeps.append) == [{"i": 1}] and sleeps == [1, 2]


def test_gives_up_and_rejects_non_retryable():
    with pytest.raises(IngestError):
        fetch_all(pages(*[(503, {})] * 4), "u")
    with pytest.raises(IngestError):
        fetch_all(pages((404, {})), "u")


def test_validation_quarantine():
    ok = {"order_id": "1", "customer_id": "c", "total": 5.0, "currency": "USD"}
    good, bad = split([ok, dict(ok, total=-1), {"order_id": "2"}, dict(ok, currency="US")])
    assert good == [ok] and len(bad) == 3
    assert bad[1]["errors"][0] == "missing customer_id"


def test_partition_key_is_deterministic():
    assert partition_key("raw/orders", dt.date(2026, 10, 5)) == "raw/orders/year=2026/month=10/day=05/orders.parquet"
