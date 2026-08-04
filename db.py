"""
SQLite persistence for closed aggregate windows.

Gives the pipeline a queryable historical store: every tumbling window the
consumer closes gets one row here, so after a demo you can run ad-hoc SQL
against `pipeline.db` (e.g. sum of revenue, counts by event type over time).
"""
import json
import sqlite3
from contextlib import contextmanager

from config import DB_PATH

SCHEMA = """
CREATE TABLE IF NOT EXISTS aggregate_windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    window_start REAL NOT NULL,       -- epoch seconds, window lower bound (inclusive)
    window_end REAL NOT NULL,         -- epoch seconds, window upper bound (exclusive)
    consumer_name TEXT NOT NULL,
    event_counts_json TEXT NOT NULL,  -- {"order_placed": 3, "item_viewed": 10, ...}
    total_events INTEGER NOT NULL,
    revenue_total REAL NOT NULL,
    payment_failed_count INTEGER NOT NULL,
    error_rate REAL NOT NULL,         -- payment_failed / total_events, 0..1
    written_at REAL NOT NULL          -- wall-clock time the row was inserted
);
CREATE INDEX IF NOT EXISTS idx_window_start ON aggregate_windows(window_start);
"""


def init_db(db_path: str = DB_PATH) -> None:
    """Create the aggregate_windows table if it doesn't already exist."""
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()


@contextmanager
def get_connection(db_path: str = DB_PATH):
    conn = sqlite3.connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


def insert_window(
    db_path: str,
    window_start: float,
    window_end: float,
    consumer_name: str,
    event_counts: dict,
    revenue_total: float,
    payment_failed_count: int,
    written_at: float,
) -> None:
    """Insert one closed-window aggregate row."""
    total_events = sum(event_counts.values())
    error_rate = (payment_failed_count / total_events) if total_events else 0.0
    with get_connection(db_path) as conn:
        conn.execute(
            """
            INSERT INTO aggregate_windows (
                window_start, window_end, consumer_name, event_counts_json,
                total_events, revenue_total, payment_failed_count, error_rate,
                written_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                window_start,
                window_end,
                consumer_name,
                json.dumps(event_counts),
                total_events,
                revenue_total,
                payment_failed_count,
                error_rate,
                written_at,
            ),
        )
        conn.commit()


def fetch_recent_windows(db_path: str = DB_PATH, limit: int = 50):
    """Return the most recent N windows as a list of dict rows (newest last)."""
    with get_connection(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM aggregate_windows ORDER BY window_start DESC LIMIT ?",
            (limit,),
        ).fetchall()
    rows = [dict(r) for r in rows]
    rows.reverse()  # oldest first, for charting
    return rows
