# helpers.py
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any


def parse_iso(ts: str) -> datetime:
    """
    Parse ISO timestamps like:
      - 2024-05-11T00:00:00Z
      - 2024-05-11T00:00:00.123456Z
      - 2024-05-11T00:00:00+00:00
    Returns a timezone-aware UTC datetime.
    """
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def hour_id_from_dt(dt: datetime) -> str:
    """
    hour_id = UTC date+hour, e.g. "2024-05-11T13:00Z"
    """
    dt_utc = dt.astimezone(timezone.utc)
    h = dt_utc.replace(minute=0, second=0, microsecond=0)
    return h.isoformat().replace("+00:00", "Z")


def floor_to_bucket(dt: datetime, bucket_minutes: int) -> datetime:
    dt_utc = dt.astimezone(timezone.utc)
    floored = dt_utc.replace(
        minute=(dt_utc.minute // bucket_minutes) * bucket_minutes,
        second=0,
        microsecond=0,
    )
    return floored


def bucket_end(bucket_start: datetime, bucket_minutes: int) -> datetime:
    return bucket_start + timedelta(minutes=bucket_minutes)


def safe_int(v: Any, default: int = 0) -> int:
    try:
        if v is None:
            return default
        return int(v)
    except Exception:
        return default


def safe_float(v: Any, default: float = 0.0) -> float:
    try:
        if v is None:
            return default
        return float(v)
    except Exception:
        return default


def clip(x, lo, hi):
    if x < lo:
        return lo
    if x > hi:
        return hi
    return x
