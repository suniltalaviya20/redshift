import os
import re
import pandas as pd
import psycopg

# ---------------------------------
# CONFIG
# ---------------------------------
PG_DSN = "postgresql://metrics:metrics@localhost:5432/metricsdb"
OUT_DIR = "exports_all_tables_csv"


def safe_filename(name: str) -> str:
    """Make table name safe for filenames."""
    return re.sub(r"[^a-zA-Z0-9_.-]+", "_", name)


def main():
    os.makedirs(OUT_DIR, exist_ok=True)

    with psycopg.connect(PG_DSN) as conn:
        # 1) Get all table names in the 'public' schema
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
            print("No tables found in public schema.")
            return

        table_names = tables["tablename"].tolist()
        print(f"Found {len(table_names)} tables: {table_names}")

        # 2) Export each table to CSV
        for t in table_names:
            df = pd.read_sql_query(f'SELECT * FROM public."{t}";', conn)
            out_path = os.path.join(OUT_DIR, f"{safe_filename(t)}.csv")
            df.to_csv(out_path, index=False)
            print(f"✅ Exported {t}: {len(df)} rows -> {out_path}")

    print(f"\n🎉 Done. CSVs saved in: {OUT_DIR}")


if __name__ == "__main__":
    main()
