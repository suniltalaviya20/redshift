# db.py
from __future__ import annotations

import psycopg


def ensure_db_pg(conn: psycopg.Connection):
    """
    Creates tables if they don't exist.
    hour_id = "YYYY-MM-DDTHH:00Z" (TEXT)
    bucket_start is a 5-minute TIMESTAMPTZ
    """
    with conn.cursor() as cur:
        cur.execute("""
        CREATE TABLE IF NOT EXISTS system_metrics_5min (
          hour_id TEXT NOT NULL,
          bucket_start TIMESTAMPTZ NOT NULL,
          deployment_type TEXT NOT NULL,

          running_count BIGINT NOT NULL,
          queued_count BIGINT NOT NULL,

          scanned_mb DOUBLE PRECISION NOT NULL,
          spilled_mb DOUBLE PRECISION NOT NULL,
          exec_ms BIGINT NOT NULL,

          queue_pressure DOUBLE PRECISION NOT NULL,
          spill_pressure DOUBLE PRECISION NOT NULL,
          pressure_level TEXT NOT NULL,

          throughput_mb_s DOUBLE PRECISION NOT NULL,

          inserted_at TIMESTAMPTZ NOT NULL DEFAULT now(),

          PRIMARY KEY (hour_id, bucket_start, deployment_type)
        );
        """)

        cur.execute("""
        CREATE TABLE IF NOT EXISTS instance_topk_5min (
          hour_id TEXT NOT NULL,
          bucket_start TIMESTAMPTZ NOT NULL,
          deployment_type TEXT NOT NULL,
          instance_id BIGINT NOT NULL,

          running_count BIGINT NOT NULL,
          scanned_mb DOUBLE PRECISION NOT NULL,
          spilled_mb DOUBLE PRECISION NOT NULL,

          inserted_at TIMESTAMPTZ NOT NULL DEFAULT now(),

          PRIMARY KEY (hour_id, bucket_start, deployment_type, instance_id)
        );
        """)

        cur.execute("CREATE INDEX IF NOT EXISTS idx_sys_hour_bucket ON system_metrics_5min(hour_id, bucket_start DESC);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_inst_hour_bucket ON instance_topk_5min(hour_id, bucket_start DESC);")

    conn.commit()


def pressure_level(queue_pressure: float, spill_pressure: float) -> str:
    if spill_pressure > 0.6 or queue_pressure > 0.6:
        return "HIGH"
    if spill_pressure > 0.3 or queue_pressure > 0.3:
        return "MEDIUM"
    return "LOW"


def write_bucket_dep_pg(
    conn: psycopg.Connection,
    hour_id: str,
    bucket_start,
    deployment_type: str,
    system_agg: dict,
    inst_agg: dict,
    enable_topk: bool,
    topk_n: int,
):
    """
    system_agg[(hour_id, bucket_start, dep)] = (running, queued, scanned_mb, spilled_mb, exec_ms)
    inst_agg[(hour_id, bucket_start, dep, instance_id)] = (running, scanned_mb, spilled_mb)

    Overwrite upserts are correct for SINGLE consumer.
    """
    key = (hour_id, bucket_start, deployment_type)
    running, queued, scanned, spilled, exec_ms = system_agg.get(key, (0, 0, 0.0, 0.0, 0))

    denom_queue = running + queued
    queue_p = (queued / denom_queue) if denom_queue > 0 else 0.0

    denom_spill = scanned + spilled
    spill_p = (spilled / denom_spill) if denom_spill > 0 else 0.0

    level = pressure_level(queue_p, spill_p)
    throughput = (scanned / (exec_ms / 1000.0)) if exec_ms > 0 else 0.0

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO system_metrics_5min
              (hour_id, bucket_start, deployment_type,
               running_count, queued_count,
               scanned_mb, spilled_mb, exec_ms,
               queue_pressure, spill_pressure, pressure_level,
               throughput_mb_s)
            VALUES (%s, %s, %s,
                    %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s)
            ON CONFLICT (hour_id, bucket_start, deployment_type) DO UPDATE SET
              running_count   = EXCLUDED.running_count,
              queued_count    = EXCLUDED.queued_count,
              scanned_mb      = EXCLUDED.scanned_mb,
              spilled_mb      = EXCLUDED.spilled_mb,
              exec_ms         = EXCLUDED.exec_ms,
              queue_pressure  = EXCLUDED.queue_pressure,
              spill_pressure  = EXCLUDED.spill_pressure,
              pressure_level  = EXCLUDED.pressure_level,
              throughput_mb_s = EXCLUDED.throughput_mb_s,
              inserted_at     = now();
            """,
            (
                hour_id, bucket_start, deployment_type,
                int(running), int(queued),
                float(scanned), float(spilled), int(exec_ms),
                float(queue_p), float(spill_p), level,
                float(throughput),
            ),
        )

        # Collect instance rows for this bucket
        rows = []
        for (hid, bs, dep, inst_id), (r, sc, sp) in inst_agg.items():
            if hid == hour_id and bs == bucket_start and dep == deployment_type:
                rows.append((hour_id, bucket_start, deployment_type, int(inst_id), int(r), float(sc), float(sp)))

        if rows:
            if enable_topk:
                rows.sort(key=lambda x: x[5], reverse=True)  # scanned_mb desc
                rows = rows[:topk_n]

            cur.executemany(
                """
                INSERT INTO instance_topk_5min
                  (hour_id, bucket_start, deployment_type, instance_id,
                   running_count, scanned_mb, spilled_mb)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (hour_id, bucket_start, deployment_type, instance_id) DO UPDATE SET
                  running_count = EXCLUDED.running_count,
                  scanned_mb    = EXCLUDED.scanned_mb,
                  spilled_mb    = EXCLUDED.spilled_mb,
                  inserted_at   = now();
                """,
                rows,
            )

    conn.commit()
