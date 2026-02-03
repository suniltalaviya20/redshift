# config.py

# Kafka
BOOTSTRAP = "localhost:9092"
TOPIC = "redshift_queries"
GROUP_ID = "metrics-consumer-hourid-v1"

# Postgres (if consumer runs on HOST)
PG_DSN = "postgresql://metrics:metrics@localhost:5432/metricsdb"
# If consumer runs inside docker-compose, use:
# PG_DSN = "postgresql://metrics:metrics@postgres:5432/metricsdb"

# Bucketing
BUCKET_MINUTES = 5
ALLOWED_LATENESS_BUCKETS = 0  # set 1 or 2 if events can arrive late/out-of-order

# Caps to protect DB from outliers
CAP_QUEUE_MS = 2 * 60 * 60 * 1000          # 2 hours
CAP_EXEC_MS = 24 * 60 * 60 * 1000          # 24 hours
CAP_SCANNED_MB = 2_000_000.0
CAP_SPILLED_MB = 2_000_000.0

# Optional: store only top-K instances per bucket (by scanned_mb)
ENABLE_INSTANCE_TOPK = True
TOPK_INSTANCES_PER_BUCKET = 20
