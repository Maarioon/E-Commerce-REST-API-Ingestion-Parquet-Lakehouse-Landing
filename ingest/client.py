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
