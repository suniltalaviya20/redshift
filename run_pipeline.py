import subprocess
import time
import psycopg
import os
import shutil
import pandas as pd
import re

COMPOSE_FILE = "docker-compose.yml"
PG_DSN = "postgresql://metrics:metrics@localhost:5432/metricsdb"
OUT_DIR = "exports_all_tables_csv"


def run(cmd):
    print(">>", " ".join(cmd))
    subprocess.run(cmd, check=True)


def wait_for_postgres(timeout=180):
    start = time.time()
    last_err = None
    while time.time() - start < timeout:
        try:
            with psycopg.connect(PG_DSN, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1;")
            print("Postgres ready ✅")
            return
        except Exception as e:
            last_err = e
            time.sleep(2)
    raise RuntimeError(f"Postgres did not become ready. Last error: {last_err}")


def wait_until_public_empty(timeout=120):
    """Wait until reset-postgres has actually cleared the public schema."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            with psycopg.connect(PG_DSN, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) FROM pg_tables WHERE schemaname='public';")
                    n_tables = cur.fetchone()[0]
            if n_tables == 0:
                print("Public schema is empty ✅")
                return
            print(f"Waiting for reset... tables still present: {n_tables}")
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError("Reset did not finish in time (public schema not empty).")


def safe_filename(name):
    return re.sub(r"[^a-zA-Z0-9_.-]+", "_", name)


def main():
    # 1) Stop stack and wipe volumes (clean DB)
    run(["docker", "compose", "-f", COMPOSE_FILE, "down", "-v"])

    # 2) Start postgres + kafka
    run(["docker", "compose", "-f", COMPOSE_FILE, "up", "-d", "postgres", "kafka"])

    # 3) Wait for postgres health
    wait_for_postgres()

    # 4) Run reset-postgres explicitly and WAIT for it to complete
    #    This guarantees drop-all logic is applied before exporting.
    run(["docker", "compose", "-f", COMPOSE_FILE, "run", "--rm", "reset-postgres"])

    # 5) Confirm schema is empty (extra safety)
    wait_until_public_empty()

    # 6) Clean export folder
    if os.path.exists(OUT_DIR):
        shutil.rmtree(OUT_DIR)
    os.makedirs(OUT_DIR, exist_ok=True)

    # 7) Export tables (should be none until your consumer creates them)
    with psycopg.connect(PG_DSN) as conn:
        tables = pd.read_sql_query(
            """
            SELECT tablename
            FROM pg_catalog.pg_tables
            WHERE schemaname = 'public'
            ORDER BY tablename;
            """,
            conn,
        )

        if tables.empty:
            print("No tables to export (DB is clean) ✅")
            return

        for t in tables["tablename"]:
            df = pd.read_sql_query(f'SELECT * FROM public."{t}"', conn)
            out = os.path.join(OUT_DIR, f"{safe_filename(t)}.csv")
            df.to_csv(out, index=False)
            print(f"✅ Exported {t} -> {out}")


if __name__ == "__main__":
    main()
