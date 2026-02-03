import json
import math
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
from confluent_kafka import Producer

import pyarrow as pa
import pyarrow.dataset as ds


# -----------------------------
# Kafka config (kept INSIDE file as requested)
# -----------------------------
BOOTSTRAP = "localhost:9092"
TOPIC = "redshift_queries"

# -----------------------------
# Input + window config (kept INSIDE file as requested)
# -----------------------------
PARQUET_PATH = "unfiltered.parquet"   # <-- put your parquet path here

# Example: stream 2 hours of data, one hour per window
MINUTES_NEEDED = 180
CHUNK_MINUTES = 5

# "max row detail" that helps you decide how much data to send
MAX_ROWS_PER_BATCH = 5_000

# Arrow batch size (controls memory)
ARROW_BATCH_ROWS = 50_000

# Flush strategy: for smooth/high throughput, flush once per window
FLUSH_EACH_BATCH = False


# -----------------------------
# Replay speed control
# -----------------------------
# Requirement: stream 1 hour of data in 1 minute => 60 seconds per hour
SECONDS_PER_HOUR = 1

# Smooth pacing: spreads messages evenly across the target window duration
ENABLE_SMOOTH_PACING = True


# -----------------------------
# Cleaning defaults (producer-side)
# -----------------------------
DEFAULT_DEPLOYMENT_TYPE = "provisioned"  # or "serverless"
INT_COLS = ["queue_duration_ms", "execution_duration_ms"]
FLOAT_COLS = ["mbytes_scanned", "mbytes_spilled"]


# -----------------------------
# Helpers
# -----------------------------
def floor_to_minutes(dt: datetime, step_minutes: int) -> datetime:
    floored_minute = (dt.minute // step_minutes) * step_minutes
    return dt.replace(minute=floored_minute, second=0, microsecond=0)


def to_naive_utc(dt: datetime) -> datetime:
    # Arrow parquet timestamps are often naive; filter must match parquet type
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def ensure_utc_series(s: pd.Series) -> pd.Series:
    """
    Make a pandas datetime series UTC-aware.
    If timestamps are naive -> assume UTC.
    """
    dt = pd.to_datetime(s, errors="coerce")
    try:
        if getattr(dt.dt, "tz", None) is None:
            return dt.dt.tz_localize("UTC")
        return dt.dt.tz_convert("UTC")
    except Exception:
        return pd.to_datetime(s, utc=True, errors="coerce")


def to_iso_z(ts) -> str | None:
    if ts is None or (isinstance(ts, float) and math.isnan(ts)):
        return None
    dt = pd.to_datetime(ts, utc=True, errors="coerce")
    if pd.isna(dt):
        return None
    return dt.isoformat().replace("+00:00", "Z")


def delivery_cb(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")


def _nan_to_none(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


def clean_df_for_consumer(df: pd.DataFrame) -> pd.DataFrame:
    """
    Producer-side cleaning:
    - arrival_timestamp -> ISO Z string
    - deployment_type -> ensure exists & valid
    - numeric cols -> coerce, fill NA, clip to >=0
    - instance_id -> int or None
    """
    if "arrival_timestamp" not in df.columns:
        raise ValueError("Parquet missing required column: arrival_timestamp")

    # ensure timestamp is UTC-aware then convert to ISO Z
    df["arrival_timestamp"] = ensure_utc_series(df["arrival_timestamp"])
    df["arrival_timestamp"] = df["arrival_timestamp"].apply(to_iso_z)

    # drop rows with invalid timestamp
    df = df[df["arrival_timestamp"].notna()].copy()

    # deployment_type
    if "deployment_type" not in df.columns:
        df["deployment_type"] = DEFAULT_DEPLOYMENT_TYPE
    else:
        df["deployment_type"] = (
            df["deployment_type"].fillna(DEFAULT_DEPLOYMENT_TYPE).astype(str).str.strip()
        )
        df.loc[~df["deployment_type"].isin(["provisioned", "serverless"]), "deployment_type"] = DEFAULT_DEPLOYMENT_TYPE

    # numeric columns (coerce -> fill -> clip)
    for c in INT_COLS:
        if c not in df.columns:
            df[c] = 0
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0).clip(lower=0).astype("int64")

    for c in FLOAT_COLS:
        if c not in df.columns:
            df[c] = 0.0
        df[c] = pd.to_numeric(df[c], errors="coerce").fillna(0.0).clip(lower=0.0).astype("float64")

    # instance_id (optional but used for partitioning + instance metrics)
    if "instance_id" in df.columns:
        inst = pd.to_numeric(df["instance_id"], errors="coerce")
        df["instance_id"] = inst.where(inst.notna(), None)
    else:
        df["instance_id"] = None

    return df


def partition_key_instance_id(row: dict) -> bytes:
    """
    Partition by instance_id for per-instance ordering.
    Fallback to 'unknown' if missing.
    """
    inst = row.get("instance_id")
    try:
        inst = int(inst) if inst is not None else None
    except Exception:
        inst = None
    return (str(inst) if inst is not None else "unknown").encode("utf-8")


def collect_clean_records_for_window(scanner) -> list[dict]:
    """
    Collect and clean all records for a single time window.
    (Needed to compute smooth pacing rate based on total rows in window.)
    """
    out: list[dict] = []
    for arrow_batch in scanner.to_batches():
        df = arrow_batch.to_pandas()
        if df.empty:
            continue
        df = clean_df_for_consumer(df)
        if df.empty:
            continue
        recs = df.to_dict(orient="records")
        out.extend(recs)
    return out


# -----------------------------
# Main producer
# -----------------------------
def main():
    dataset = ds.dataset(PARQUET_PATH, format="parquet")
    schema_names = set(dataset.schema.names)
    if "arrival_timestamp" not in schema_names:
        raise ValueError("Parquet missing required column: arrival_timestamp")

    # ---- Find min timestamp without loading all data ----
    min_ts = None
    scanner_min = dataset.scanner(columns=["arrival_timestamp"], batch_size=ARROW_BATCH_ROWS)

    for batch in scanner_min.to_batches():
        col = batch.column(0).to_pandas()
        s = pd.to_datetime(col, errors="coerce")  # keep naive (matches timestamp[us] often)
        if s.notna().any():
            bmin = s.min()
            if min_ts is None or bmin < min_ts:
                min_ts = bmin

    if min_ts is None:
        print("No valid timestamps found.")
        return

    # Treat parquet naive timestamps as UTC for window logic
    start_dt_naive = min_ts.to_pydatetime()
    start_dt_aware = start_dt_naive.replace(tzinfo=timezone.utc)
    start_window_aware = floor_to_minutes(start_dt_aware, CHUNK_MINUTES)
    end_time_aware = start_window_aware + timedelta(minutes=MINUTES_NEEDED)

    seconds_per_window = (SECONDS_PER_HOUR * CHUNK_MINUTES) / 60.0

    print("✅ Streaming parquet in batches (memory-safe) + cleaning + smooth pacing")
    print(f"   parquet={PARQUET_PATH}")
    print(f"   start_window={start_window_aware.isoformat()}  end_time={end_time_aware.isoformat()}")
    print(f"   minutes_needed={MINUTES_NEEDED}  chunk_minutes={CHUNK_MINUTES}")
    print(f"   arrow_batch_rows={ARROW_BATCH_ROWS}  max_rows_per_batch={MAX_ROWS_PER_BATCH}")
    print(f"   partition_key=instance_id (fallback 'unknown')")
    print(f"   pacing: 1 hour -> {SECONDS_PER_HOUR}s  (per {CHUNK_MINUTES}min window -> {seconds_per_window:.2f}s)")
    print(f"   smooth_pacing={ENABLE_SMOOTH_PACING}")

    p = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "linger.ms": 20,
            "compression.type": "snappy",
        }
    )

    total_sent = 0
    window_idx = 0
    current_aware = start_window_aware

    while current_aware < end_time_aware:
        window_start_aware = current_aware
        window_end_aware = current_aware + timedelta(minutes=CHUNK_MINUTES)

        print(f"➡️ window[{window_idx}] {window_start_aware.isoformat()} -> {window_end_aware.isoformat()}")
        window_t0 = time.monotonic()

        # Arrow filter MUST be naive to match timestamp column type in parquet (often naive)
        ws = to_naive_utc(window_start_aware)
        we = to_naive_utc(window_end_aware)

        filt = (ds.field("arrival_timestamp") >= pa.scalar(ws)) & (ds.field("arrival_timestamp") < pa.scalar(we))
        cols_to_read = list(dataset.schema.names)

        scanner = dataset.scanner(
            filter=filt,
            columns=cols_to_read,
            batch_size=ARROW_BATCH_ROWS,
        )

        # Collect all records for this window so we can pace smoothly across the whole minute
        records = collect_clean_records_for_window(scanner)
        window_total_rows = len(records)

        if window_total_rows == 0:
            print(f"✅ window[{window_idx}] rows_sent=0 (no rows in this time range)")
            # still honor pacing so total wall-clock matches requirement
            target_seconds = seconds_per_window
            elapsed = time.monotonic() - window_t0
            if elapsed < target_seconds:
                time.sleep(target_seconds - elapsed)
            current_aware = window_end_aware
            window_idx += 1
            continue

        target_seconds = seconds_per_window
        per_msg_sleep = (target_seconds / window_total_rows) if ENABLE_SMOOTH_PACING else 0.0

        sent_in_window = 0
        batch_idx = 0

        for i in range(0, window_total_rows, MAX_ROWS_PER_BATCH):
            chunk = records[i : i + MAX_ROWS_PER_BATCH]

            for row in chunk:
                row = {k: _nan_to_none(v) for k, v in row.items()}
                key = partition_key_instance_id(row)
                value = json.dumps(row).encode("utf-8")

                p.produce(TOPIC, key=key, value=value, callback=delivery_cb)
                p.poll(0)

                if per_msg_sleep > 0:
                    time.sleep(per_msg_sleep)

            if FLUSH_EACH_BATCH:
                p.flush()

            sent = len(chunk)
            sent_in_window += sent
            total_sent += sent

            print(f"   ↳ batch[{batch_idx}] rows_sent={sent} (window_total={sent_in_window}/{window_total_rows})")
            batch_idx += 1

        if not FLUSH_EACH_BATCH:
            p.flush()

        elapsed = time.monotonic() - window_t0
        # If sending was faster than target (it shouldn't be with smooth pacing, but just in case),
        # sleep to match the exact duration.
        if elapsed < target_seconds:
            time.sleep(target_seconds - elapsed)
            elapsed = time.monotonic() - window_t0

        print(f"✅ window[{window_idx}] rows_sent={sent_in_window} batches={batch_idx} wall_time={elapsed:.2f}s")

        current_aware = window_end_aware
        window_idx += 1

    print(f"✅ Done. Total rows sent: {total_sent} to topic={TOPIC}")


if __name__ == "__main__":
    main()
