"""
Streamlit dashboard: live view over the Redis Streams pipeline plus the
SQLite historical store.

Auto-refreshes every 2 seconds. Shows:
  - live event throughput (events/sec, rolling)
  - running aggregate table (counts/revenue/error-rate by window, from SQLite)
  - consumer-group lag over time, with a status-colored stat tile
  - raw recent-events feed (straight off the `events` stream)

If Redis isn't reachable, or there are zero active consumers, the dashboard
shows an explicit state rather than crashing.

Run with: streamlit run dashboard.py
"""
import json
import time

import altair as alt
import pandas as pd
import redis
import streamlit as st

from config import (
    AGG_SNAPSHOT_HASH,
    CONSUMER_GROUP,
    DB_PATH,
    METRICS_HASH,
    REDIS_DB,
    REDIS_HOST,
    REDIS_PORT,
    STREAM_NAME,
)
from db import fetch_recent_windows, init_db

# --- Palette (validated default, see dataviz skill references/palette.md) ---
SERIES_BLUE = "#2a78d6"
STATUS_GOOD = "#0ca30c"
STATUS_WARNING = "#fab219"
STATUS_CRITICAL = "#d03b3b"
MUTED_INK = "#898781"
GRIDLINE = "#e1e0d9"

st.set_page_config(page_title="Streaming Pipeline Dashboard", layout="wide")
st.title("Real-Time Streaming Pipeline")
st.caption("Redis Streams producer -> consumer group -> windowed aggregates -> SQLite")

REFRESH_SECONDS = 2
LAG_WARNING_THRESHOLD = 50
LAG_CRITICAL_THRESHOLD = 200


@st.cache_resource
def get_redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)


def altair_line(df: pd.DataFrame, x: str, y: str, y_title: str, color: str = SERIES_BLUE):
    """A single-series line chart per the dataviz mark spec: 2px line, thin
    recessive gridlines/axes, no legend needed for one series."""
    return (
        alt.Chart(df)
        .mark_line(strokeWidth=2, color=color)
        .encode(
            x=alt.X(f"{x}:T", title="time", axis=alt.Axis(gridColor=GRIDLINE, labelColor=MUTED_INK, titleColor=MUTED_INK)),
            y=alt.Y(f"{y}:Q", title=y_title, axis=alt.Axis(gridColor=GRIDLINE, labelColor=MUTED_INK, titleColor=MUTED_INK)),
        )
        .properties(height=220)
    )


def lag_status(lag: int) -> tuple[str, str]:
    if lag >= LAG_CRITICAL_THRESHOLD:
        return "Critical", STATUS_CRITICAL
    if lag >= LAG_WARNING_THRESHOLD:
        return "Warning", STATUS_WARNING
    return "Healthy", STATUS_GOOD


# --- Connectivity check -----------------------------------------------------
client = get_redis_client()
try:
    client.ping()
except redis.exceptions.ConnectionError:
    st.error(
        f"Could not connect to Redis at {REDIS_HOST}:{REDIS_PORT}.\n\n"
        "Start it first: `docker-compose up -d`, then reload this page."
    )
    st.stop()

init_db(DB_PATH)

# --- Session-state history buffers (survive across the auto-refresh reruns) -
if "throughput_history" not in st.session_state:
    st.session_state.throughput_history = []
if "lag_history" not in st.session_state:
    st.session_state.lag_history = []

MAX_HISTORY_POINTS = 120  # ~4 minutes at 2s refresh

# --- Pull current metrics ---------------------------------------------------
metrics = client.hgetall(METRICS_HASH)
now = time.time()

throughput_keys = [k for k in metrics if k.endswith(":throughput")]
active_consumers = [k.rsplit(":", 1)[0] for k in throughput_keys]
total_throughput = sum(float(metrics[k]) for k in throughput_keys) if throughput_keys else 0.0

group_lag_key = f"{CONSUMER_GROUP}:lag"
group_pending_key = f"{CONSUMER_GROUP}:pending"
lag = int(float(metrics.get(group_lag_key, 0)))
pending = int(float(metrics.get(group_pending_key, 0)))

st.session_state.throughput_history.append({"time": pd.Timestamp.now(), "events_per_sec": total_throughput})
st.session_state.lag_history.append({"time": pd.Timestamp.now(), "lag": lag})
st.session_state.throughput_history = st.session_state.throughput_history[-MAX_HISTORY_POINTS:]
st.session_state.lag_history = st.session_state.lag_history[-MAX_HISTORY_POINTS:]

# Detect the "no consumers active" state explicitly rather than letting an
# empty-metrics dashboard look broken.
consumers_active = any((now - float(metrics.get(f"{c}:last_seen", 0))) < 10 for c in active_consumers) if active_consumers else False

if not consumers_active:
    st.warning(
        "No active consumers detected. The `events` stream is growing and lag will "
        "increase until a `consumer.py` instance is started."
    )

# --- Row 1: throughput + lag stat tile --------------------------------------
col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("Event throughput (events/sec, rolling)")
    tdf = pd.DataFrame(st.session_state.throughput_history)
    if len(tdf) >= 2:
        st.altair_chart(altair_line(tdf, "time", "events_per_sec", "events/sec"), use_container_width=True)
    else:
        st.caption("Collecting data...")

with col2:
    st.subheader("Consumer-group lag")
    label, color = lag_status(lag)
    st.markdown(
        f"""
        <div style="border:1px solid {GRIDLINE}; border-radius:8px; padding:16px;">
          <div style="font-size:2.2rem; font-weight:600; color:{color};">{lag}</div>
          <div style="color:{MUTED_INK};">messages behind &middot; <span style="color:{color}; font-weight:600;">{label}</span></div>
          <div style="color:{MUTED_INK}; margin-top:4px;">{pending} pending (unacked)</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

ldf = pd.DataFrame(st.session_state.lag_history)
if len(ldf) >= 2:
    st.altair_chart(altair_line(ldf, "time", "lag", "lag (messages)", color=color), use_container_width=True)

# --- Latest window at a glance (from the snapshot hash, not SQLite) ---------
latest_snapshot_raw = client.hget(AGG_SNAPSHOT_HASH, "latest")
if latest_snapshot_raw:
    snap = json.loads(latest_snapshot_raw)
    st.caption(
        f"Latest window at a glance: "
        f"{pd.to_datetime(float(snap['window_start']), unit='s').strftime('%H:%M:%S')} "
        f"-- {snap['total_events']} events, ${snap['revenue_total']} revenue, "
        f"error rate {snap['error_rate']} (consumer: {snap['consumer_name']})"
    )

# --- Row 2: running aggregate table -----------------------------------------
st.subheader("Windowed aggregates (from SQLite)")
windows = fetch_recent_windows(DB_PATH, limit=50)
if windows:
    rows = []
    for w in windows:
        counts = json.loads(w["event_counts_json"])
        rows.append(
            {
                "window_start": pd.to_datetime(w["window_start"], unit="s"),
                "consumer": w["consumer_name"],
                "total_events": w["total_events"],
                "revenue_total": w["revenue_total"],
                "payment_failed": w["payment_failed_count"],
                "error_rate": w["error_rate"],
                "order_placed": counts.get("order_placed", 0),
                "item_viewed": counts.get("item_viewed", 0),
                "cart_abandoned": counts.get("cart_abandoned", 0),
            }
        )
    df = pd.DataFrame(rows)
    st.dataframe(df, use_container_width=True, hide_index=True)

    st.caption("Revenue per window")
    # Each consumer writes its own row per window (keyed by consumer_name), so
    # a window with multiple active consumers has multiple rows here. Sum by
    # window_start first so the chart shows one true total-revenue bar per
    # window rather than several adjacent partial-revenue bars.
    rev_by_window = df.groupby("window_start", as_index=False)["revenue_total"].sum()
    rev_chart = (
        alt.Chart(rev_by_window)
        .mark_bar(color=SERIES_BLUE, cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=alt.X("window_start:T", title="window", axis=alt.Axis(gridColor=GRIDLINE, labelColor=MUTED_INK, titleColor=MUTED_INK)),
            y=alt.Y("revenue_total:Q", title="revenue ($)", axis=alt.Axis(gridColor=GRIDLINE, labelColor=MUTED_INK, titleColor=MUTED_INK)),
        )
        .properties(height=200)
    )
    st.altair_chart(rev_chart, use_container_width=True)
else:
    st.caption("No aggregate windows written yet -- start producer.py and consumer.py.")

# --- Row 3: raw recent events feed ------------------------------------------
st.subheader("Raw recent events (live feed)")
try:
    recent = client.xrevrange(STREAM_NAME, count=20)
except redis.exceptions.ResponseError:
    recent = []

if recent:
    feed_rows = []
    for msg_id, fields in recent:
        feed_rows.append(
            {
                "id": msg_id,
                "event_type": fields.get("event_type"),
                "ts": pd.to_datetime(float(fields.get("ts", 0)), unit="s"),
                "revenue": fields.get("revenue", ""),
                "user_id": fields.get("user_id", ""),
            }
        )
    st.dataframe(pd.DataFrame(feed_rows), use_container_width=True, hide_index=True)
else:
    st.caption("No events on the stream yet -- start producer.py.")

# --- Active consumers table --------------------------------------------------
if active_consumers:
    st.subheader("Active consumers")
    crows = []
    for c in active_consumers:
        last_seen = float(metrics.get(f"{c}:last_seen", 0))
        crows.append(
            {
                "consumer": c,
                "throughput (msgs/sec)": metrics.get(f"{c}:throughput", "0"),
                "last_seen_sec_ago": round(now - last_seen, 1) if last_seen else None,
            }
        )
    st.dataframe(pd.DataFrame(crows), use_container_width=True, hide_index=True)

# --- Auto-refresh ------------------------------------------------------------
time.sleep(REFRESH_SECONDS)
st.rerun()
