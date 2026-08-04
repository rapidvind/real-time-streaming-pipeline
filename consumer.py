"""
Consumer-group reader / windowed aggregator / metrics publisher.

Joins a Redis Streams consumer group, reads events, buckets them into fixed
tumbling windows keyed off the *event-embedded* producer timestamp (not
wall-clock arrival time -- so a burst of late/out-of-order arrivals within
WINDOW_SIZE_SECONDS + a small grace tolerance still lands in the correct
window). On window close it:
  - writes the aggregate to the `aggregates` Redis stream (queryable "live" view)
  - writes a snapshot to a Redis hash (dashboard's "latest window" view)
  - persists the window to SQLite (queryable historical store)
Then XACKs the underlying messages.

Also periodically reclaims stale pending messages from crashed/killed
consumers via XAUTOCLAIM, demonstrating at-least-once delivery / no data loss.

Usage:
    python consumer.py --consumer-name worker-1
"""
import argparse
import json
import sys
import time
from collections import Counter, defaultdict

import redis

from config import (
    AGGREGATES_STREAM,
    AGG_SNAPSHOT_HASH,
    CONSUMER_GROUP,
    METRICS_HASH,
    PENDING_IDLE_MS,
    REDIS_DB,
    REDIS_HOST,
    REDIS_PORT,
    STREAM_NAME,
    WINDOW_SIZE_SECONDS,
)
from db import init_db, insert_window

# How far behind wall-clock a window's upper edge must be before we consider
# it "closed" and safe to flush -- gives late/out-of-order events a grace
# period to still land in the right bucket.
WINDOW_GRACE_SECONDS = 3.0

# Rolling throughput is computed over this trailing window.
THROUGHPUT_WINDOW_SECONDS = 5.0


def make_connection() -> redis.Redis:
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)


def ensure_group(client: redis.Redis) -> None:
    """Create the consumer group (and stream, via MKSTREAM) if it doesn't
    already exist. BUSYGROUP means it's already there -- not an error."""
    try:
        client.xgroup_create(STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True)
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


class WindowAggregator:
    """Accumulates per-window counters and flushes closed windows."""

    def __init__(self, consumer_name: str, db_path: str):
        self.consumer_name = consumer_name
        self.db_path = db_path
        # window_start -> {"counts": Counter, "revenue": float, "payment_failed": int}
        self.windows: dict[float, dict] = defaultdict(
            lambda: {"counts": Counter(), "revenue": 0.0, "payment_failed": 0}
        )

    def add(self, event: dict) -> None:
        ts = float(event.get("ts", time.time()))
        window_start = (ts // WINDOW_SIZE_SECONDS) * WINDOW_SIZE_SECONDS
        bucket = self.windows[window_start]
        event_type = event.get("event_type", "unknown")
        bucket["counts"][event_type] += 1
        if event_type == "order_placed":
            bucket["revenue"] += float(event.get("revenue", 0.0))
        elif event_type == "payment_failed":
            bucket["payment_failed"] += 1

    def flush_closed(self, client: redis.Redis) -> int:
        """Flush any window whose end time has passed (with grace tolerance).
        Returns the number of windows flushed."""
        now = time.time()
        closed = [
            ws for ws in self.windows
            if (ws + WINDOW_SIZE_SECONDS) < (now - WINDOW_GRACE_SECONDS)
        ]
        for window_start in sorted(closed):
            bucket = self.windows.pop(window_start)
            self._flush_one(client, window_start, bucket)
        return len(closed)

    def flush_all(self, client: redis.Redis) -> None:
        """Force-flush everything (used on shutdown)."""
        for window_start in sorted(self.windows.keys()):
            bucket = self.windows.pop(window_start)
            self._flush_one(client, window_start, bucket)

    def _flush_one(self, client: redis.Redis, window_start: float, bucket: dict) -> None:
        window_end = window_start + WINDOW_SIZE_SECONDS
        counts = dict(bucket["counts"])
        total = sum(counts.values())
        revenue_total = round(bucket["revenue"], 2)
        payment_failed = bucket["payment_failed"]
        error_rate = round(payment_failed / total, 4) if total else 0.0
        written_at = time.time()

        payload = {
            "window_start": f"{window_start:.3f}",
            "window_end": f"{window_end:.3f}",
            "consumer_name": self.consumer_name,
            "event_counts": json.dumps(counts),
            "total_events": str(total),
            "revenue_total": str(revenue_total),
            "payment_failed_count": str(payment_failed),
            "error_rate": str(error_rate),
        }

        # 1. Append to the aggregates stream -- the "live" queryable feed.
        client.xadd(AGGREGATES_STREAM, payload, maxlen=10_000, approximate=True)

        # 2. Snapshot hash -- dashboard reads this for "latest window" at a glance.
        client.hset(AGG_SNAPSHOT_HASH, "latest", json.dumps(payload))

        # 3. SQLite -- historical, ad-hoc-queryable store.
        insert_window(
            self.db_path,
            window_start,
            window_end,
            self.consumer_name,
            counts,
            revenue_total,
            payment_failed,
            written_at,
        )

        print(f"[{self.consumer_name}] flushed window {window_start:.0f}-{window_end:.0f} "
              f"events={total} revenue={revenue_total} error_rate={error_rate}")


def publish_metrics(client: redis.Redis, consumer_name: str, processed_timestamps: list) -> None:
    """Compute rolling throughput for this consumer and group-level lag, and
    write both into the shared `metrics` hash for the dashboard to read."""
    now = time.time()
    # Rolling throughput: count of messages processed in the trailing window.
    cutoff = now - THROUGHPUT_WINDOW_SECONDS
    recent = [t for t in processed_timestamps if t >= cutoff]
    throughput = len(recent) / THROUGHPUT_WINDOW_SECONDS

    client.hset(METRICS_HASH, f"{consumer_name}:throughput", f"{throughput:.2f}")
    client.hset(METRICS_HASH, f"{consumer_name}:last_seen", f"{now:.2f}")

    # Group-level lag: prefer XINFO GROUPS' native "lag" field (Redis 7+);
    # fall back to XLEN - entries-read if unavailable.
    try:
        groups = client.xinfo_groups(STREAM_NAME)
        for g in groups:
            if g.get("name") == CONSUMER_GROUP:
                lag = g.get("lag")
                if lag is None:
                    stream_len = client.xlen(STREAM_NAME)
                    lag = max(0, stream_len - g.get("entries-read", 0))
                pending = g.get("pending", 0)
                client.hset(METRICS_HASH, f"{CONSUMER_GROUP}:lag", str(lag))
                client.hset(METRICS_HASH, f"{CONSUMER_GROUP}:pending", str(pending))
                break
    except redis.exceptions.ResponseError:
        pass  # group/stream not ready yet


def reclaim_stale(client: redis.Redis, consumer_name: str, aggregator: "WindowAggregator", cursor: str = "0-0") -> tuple[int, str]:
    """Use XAUTOCLAIM to grab messages that have sat pending (unacked) longer
    than PENDING_IDLE_MS -- e.g. because the consumer that read them crashed.
    This is the concrete "no data loss" / at-least-once mechanism.

    Claimed messages are fed into the aggregator (same as the main
    XREADGROUP path) and then XACK'd -- otherwise they'd be "claimed" but
    never processed, silently dropping events forever.

    The cursor returned by XAUTOCLAIM must be persisted and passed back in
    on the next call; restarting from "0-0" every time means entries past
    COUNT are never reached once the pending list exceeds it. Returns
    (num_reclaimed, next_cursor) so the caller can carry the cursor forward.
    """
    try:
        next_cursor, messages, _deleted = client.xautoclaim(
            STREAM_NAME, CONSUMER_GROUP, consumer_name, min_idle_time=PENDING_IDLE_MS, start_id=cursor, count=100
        )
        if messages:
            ack_ids = []
            for msg_id, fields in messages:
                aggregator.add(fields)
                ack_ids.append(msg_id)
            client.xack(STREAM_NAME, CONSUMER_GROUP, *ack_ids)
        return len(messages), next_cursor
    except redis.exceptions.ResponseError:
        return 0, cursor


def run(consumer_name: str, db_path: str) -> None:
    try:
        client = make_connection()
        client.ping()
    except redis.exceptions.ConnectionError:
        print(
            f"ERROR: could not connect to Redis at {REDIS_HOST}:{REDIS_PORT}. Is it running?\n"
            "  -> start it with: docker-compose up -d\n",
            file=sys.stderr,
        )
        sys.exit(1)

    ensure_group(client)
    init_db(db_path)

    aggregator = WindowAggregator(consumer_name, db_path)
    processed_timestamps: list = []
    last_metrics_publish = 0.0
    last_reclaim = 0.0
    reclaim_cursor = "0-0"  # persisted across reclaim_stale calls so the scan advances

    print(f"[{consumer_name}] joined group '{CONSUMER_GROUP}' on stream '{STREAM_NAME}'. Ctrl+C to stop.")

    try:
        while True:
            now = time.time()

            # Periodically reclaim messages abandoned by dead consumers.
            if now - last_reclaim > 5.0:
                reclaimed, reclaim_cursor = reclaim_stale(client, consumer_name, aggregator, reclaim_cursor)
                if reclaimed:
                    print(f"[{consumer_name}] reclaimed {reclaimed} stale pending message(s)")
                last_reclaim = now

            # Read new messages (">" = only ones never delivered to this group).
            response = client.xreadgroup(
                CONSUMER_GROUP, consumer_name, {STREAM_NAME: ">"}, count=50, block=1000
            )

            if response:
                for _stream, messages in response:
                    ack_ids = []
                    for msg_id, fields in messages:
                        aggregator.add(fields)
                        ack_ids.append(msg_id)
                        processed_timestamps.append(time.time())
                    if ack_ids:
                        client.xack(STREAM_NAME, CONSUMER_GROUP, *ack_ids)

            # Trim throughput history so it doesn't grow unbounded.
            cutoff = time.time() - THROUGHPUT_WINDOW_SECONDS
            processed_timestamps = [t for t in processed_timestamps if t >= cutoff]

            # Flush any windows whose time has passed.
            aggregator.flush_closed(client)

            # Publish metrics every ~1s regardless of whether messages arrived,
            # so lag/throughput still update when the stream is idle.
            if time.time() - last_metrics_publish > 1.0:
                publish_metrics(client, consumer_name, processed_timestamps)
                last_metrics_publish = time.time()

    except KeyboardInterrupt:
        pass
    finally:
        print(f"[{consumer_name}] shutting down, flushing remaining windows...")
        aggregator.flush_all(client)
        publish_metrics(client, consumer_name, processed_timestamps)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Consumer-group reader / windowed aggregator.")
    parser.add_argument("--consumer-name", type=str, required=True, help="unique name for this consumer instance")
    parser.add_argument("--db-path", type=str, default="pipeline.db", help="SQLite file to write aggregate windows to")
    args = parser.parse_args()
    run(args.consumer_name, args.db_path)
