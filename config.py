"""
Shared configuration for the streaming pipeline.

Loads settings from environment variables (via a local .env file if present)
and exposes them as module-level constants used by producer.py, consumer.py,
dashboard.py and db.py.
"""
import os

from dotenv import load_dotenv

load_dotenv()  # no-op if .env doesn't exist; reads .env in cwd if it does

# --- Redis connection ---
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# --- Stream / consumer group names ---
STREAM_NAME = os.getenv("STREAM_NAME", "events")
AGGREGATES_STREAM = os.getenv("AGGREGATES_STREAM", "aggregates")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "aggregators")

# --- Redis keys for metrics / snapshots ---
METRICS_HASH = "metrics"                 # per-consumer throughput/lag snapshot
AGG_SNAPSHOT_HASH = "aggregates_snapshot"  # latest-window-per-key snapshot

# --- Producer defaults ---
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "5"))

# --- Windowing ---
WINDOW_SIZE_SECONDS = 10  # tumbling window width, keyed on event-embedded ts

# --- Stream trimming (keeps Redis memory bounded during long demos) ---
STREAM_MAXLEN = 10_000  # approximate trim target for XADD MAXLEN ~ N

# --- SQLite ---
DB_PATH = os.getenv("DB_PATH", "pipeline.db")

# --- Consumer pending/claim tuning ---
PENDING_IDLE_MS = 30_000  # a message idle this long is eligible for XCLAIM
