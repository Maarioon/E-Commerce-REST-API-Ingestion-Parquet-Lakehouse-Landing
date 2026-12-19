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
