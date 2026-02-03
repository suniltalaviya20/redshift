# consumer_main.py
from __future__ import annotations

import json
from datetime import timedelta

import psycopg
from confluent_kafka import Consumer

from config import (
    BOOTSTRAP, TOPIC, GROUP_ID, PG_DSN,
    BUCKET_MINUTES, ALLOWED_LATENESS_BUCKETS,
    CAP_QUEUE_MS, CAP_EXEC_MS, CAP_SCANNED_MB, CAP_SPILLED_MB,
    ENABLE_INSTANCE_TOPK, TOPK_INSTANCES_PER_BUCKET,
)
from helpers import (
    parse_iso, hour_id_from_dt,
    floor_to_bucket, bucket_end,
    safe_int, safe_float, clip,
)
from db import ensure_db_pg, write_bucket_dep_pg


def main():
    # DB
    conn = psycopg.connect(PG_DSN)
    ensure_db_pg(conn)

    # Kafka
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
        "max.poll.interval.ms": 15 * 60 * 1000,
    })
    c.subscribe([TOPIC])

    # Aggregates
    # system_agg[(hour_id, bucket_start, dep)] = (running, queued, scanned, spilled, exec_ms)
    system_agg = {}

    # inst_agg[(hour_id, bucket_start, dep, instance_id)] = (running, scanned, spilled)
    inst_agg = {}

    # flushing pointers per deployment_type
    next_flush_bucket = {"provisioned": None, "serverless": None}
    last_seen_bucket = {"provisioned": None, "serverless": None}

    processed = 0
    print(f"✅ Consumer started. Kafka={BOOTSTRAP} topic={TOPIC} PG={PG_DSN}")

    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue

            dep = event.get("deployment_type")
            ts = event.get("arrival_timestamp")
            if dep not in ("provisioned", "serverless") or not ts:
                continue

            try:
                arrival_dt = parse_iso(ts)
            except Exception:
                continue

            hid = hour_id_from_dt(arrival_dt)
            bucket_start = floor_to_bucket(arrival_dt, BUCKET_MINUTES)

            # init flush pointers
            if next_flush_bucket[dep] is None:
                next_flush_bucket[dep] = bucket_start
            if last_seen_bucket[dep] is None or bucket_start > last_seen_bucket[dep]:
                last_seen_bucket[dep] = bucket_start

            # clean numeric fields
            queue_ms = clip(max(0, safe_int(event.get("queue_duration_ms"), 0)), 0, CAP_QUEUE_MS)
            exec_ms  = clip(max(0, safe_int(event.get("execution_duration_ms"), 0)), 0, CAP_EXEC_MS)

            scanned_mb = clip(max(0.0, safe_float(event.get("mbytes_scanned"), 0.0)), 0.0, CAP_SCANNED_MB)
            spilled_mb = clip(max(0.0, safe_float(event.get("mbytes_spilled"), 0.0)), 0.0, CAP_SPILLED_MB)

            inst = event.get("instance_id")
            try:
                inst = int(inst) if inst is not None else None
            except Exception:
                inst = None

            # Notebook-style aggregations
            key = (hid, bucket_start, dep)
            r, q, sc, sp, ex = system_agg.get(key, (0, 0, 0.0, 0.0, 0))
            system_agg[key] = (
                r + 1,
                q + (1 if queue_ms > 0 else 0),
                sc + scanned_mb,
                sp + spilled_mb,
                ex + exec_ms,
            )

            if inst is not None:
                ikey = (hid, bucket_start, dep, inst)
                rr, sc2, sp2 = inst_agg.get(ikey, (0, 0.0, 0.0))
                inst_agg[ikey] = (rr + 1, sc2 + scanned_mb, sp2 + spilled_mb)

            processed += 1
            if processed % 5000 == 0:
                print(f"Processed {processed} events...")

            # Flush completed buckets (optionally allow lateness)
            for d in ("provisioned", "serverless"):
                if last_seen_bucket[d] is None or next_flush_bucket[d] is None:
                    continue

                safe_upto = last_seen_bucket[d] - timedelta(
                    minutes=BUCKET_MINUTES * ALLOWED_LATENESS_BUCKETS
                )

                while bucket_end(next_flush_bucket[d], BUCKET_MINUTES) <= safe_upto:
                    b_flush = next_flush_bucket[d]

                    # Flush ALL hour_ids that exist for this bucket+dep (rare edge if stream spans hours)
                    hour_ids = set()
                    for (hid2, bs2, dep2) in list(system_agg.keys()):
                        if bs2 == b_flush and dep2 == d:
                            hour_ids.add(hid2)

                    for hid2 in hour_ids:
                        write_bucket_dep_pg(
                            conn=conn,
                            hour_id=hid2,
                            bucket_start=b_flush,
                            deployment_type=d,
                            system_agg=system_agg,
                            inst_agg=inst_agg,
                            enable_topk=ENABLE_INSTANCE_TOPK,
                            topk_n=TOPK_INSTANCES_PER_BUCKET,
                        )

                        # Remove flushed aggregates from memory
                        system_agg.pop((hid2, b_flush, d), None)

                        to_del = [k for k in list(inst_agg.keys()) if k[0] == hid2 and k[1] == b_flush and k[2] == d]
                        for k in to_del:
                            inst_agg.pop(k, None)

                    next_flush_bucket[d] = b_flush + timedelta(minutes=BUCKET_MINUTES)

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        c.close()
        conn.close()


if __name__ == "__main__":
    main()
