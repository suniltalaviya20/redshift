import psycopg
import pandas as pd

DSN = "postgresql://metrics:metrics@localhost:5432/metricsdb"

with psycopg.connect(DSN) as conn:
    query = """
        SELECT *
        FROM system_metrics_5min
        ORDER BY bucket_start ASC
        LIMIT 1
    """
    df = pd.read_sql(query, conn)

print(df)
