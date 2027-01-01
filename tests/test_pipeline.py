"""Tests for the windowing, flushing and reclaim logic, against an in-memory
fakeredis server (no Docker or real Redis needed)."""
import json
import os
import sys
import time

import fakeredis
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import consumer  # noqa: E402
import producer  # noqa: E402
from config import AGGREGATES_STREAM, AGG_SNAPSHOT_HASH, CONSUMER_GROUP, STREAM_NAME, WINDOW_SIZE_SECONDS  # noqa: E402
from db import fetch_recent_windows, init_db  # noqa: E402


@pytest.fixture
def client():
    return fakeredis.FakeRedis(decode_responses=True)


@pytest.fixture
def db_path(tmp_path):
    path = str(tmp_path / "pipeline.db")
    init_db(path)
    return path


def _event(ts, event_type="item_viewed", **extra):
    return {"event_type": event_type, "ts": f"{ts:.6f}", **extra}


def test_events_bucket_by_embedded_timestamp_not_arrival_order(db_path):
    agg = consumer.WindowAggregator("w1", db_path)
    base = 1_000_000.0  # a multiple of the window size, so it starts a window
    assert base % WINDOW_SIZE_SECONDS == 0

    agg.add(_event(base + 1))
    agg.add(_event(base + WINDOW_SIZE_SECONDS + 1))   # next window
    agg.add(_event(base + WINDOW_SIZE_SECONDS - 0.01))  # arrives late, belongs to the first window

    assert sorted(agg.windows) == [base, base + WINDOW_SIZE_SECONDS]
    assert agg.windows[base]["counts"]["item_viewed"] == 2
    assert agg.windows[base + WINDOW_SIZE_SECONDS]["counts"]["item_viewed"] == 1


def test_flush_writes_stream_snapshot_and_sqlite(client, db_path):
    agg = consumer.WindowAggregator("w1", db_path)
    ts = 1_000_000.0
    agg.add(_event(ts, "order_placed", revenue="10.50"))
    agg.add(_event(ts + 1, "order_placed", revenue="4.25"))
    agg.add(_event(ts + 2, "payment_failed", reason="card_declined"))
    agg.add(_event(ts + 3, "item_viewed"))

    agg.flush_all(client)

    entries = client.xrange(AGGREGATES_STREAM)
    assert len(entries) == 1
    payload = entries[0][1]
    assert json.loads(payload["event_counts"]) == {"order_placed": 2, "payment_failed": 1, "item_viewed": 1}
    assert payload["total_events"] == "4"
    assert float(payload["revenue_total"]) == pytest.approx(14.75)
    assert float(payload["error_rate"]) == pytest.approx(0.25)

    assert json.loads(client.hget(AGG_SNAPSHOT_HASH, "latest")) == payload

    rows = fetch_recent_windows(db_path)
    assert len(rows) == 1
    assert agg.windows == {}


def test_flush_closed_waits_for_the_grace_period(client, db_path):
    agg = consumer.WindowAggregator("w1", db_path)
    now = time.time()
    agg.add(_event(now - 10 * WINDOW_SIZE_SECONDS))  # long closed
    agg.add(_event(now))                             # still open

    flushed = agg.flush_closed(client)

    assert flushed == 1
    assert len(agg.windows) == 1, "the current window must stay open"
    assert client.xlen(AGGREGATES_STREAM) == 1


def test_ensure_group_is_idempotent(client):
    consumer.ensure_group(client)
    consumer.ensure_group(client)  # BUSYGROUP must be swallowed, not raised
    groups = client.xinfo_groups(STREAM_NAME)
    assert [g["name"] for g in groups] == [CONSUMER_GROUP]


def test_reclaim_processes_messages_a_dead_consumer_left_pending(client, db_path, monkeypatch):
    consumer.ensure_group(client)
    ts = 1_000_000.0
    for i in range(5):
        client.xadd(STREAM_NAME, _event(ts + i))

    # "dead" consumer reads everything but never acks
    client.xreadgroup(CONSUMER_GROUP, "dead-worker", {STREAM_NAME: ">"}, count=10)
    assert client.xpending(STREAM_NAME, CONSUMER_GROUP)["pending"] == 5

    monkeypatch.setattr(consumer, "PENDING_IDLE_MS", 0)  # don't wait 30 s in a test
    survivor = consumer.WindowAggregator("survivor", db_path)
    reclaimed, _cursor = consumer.reclaim_stale(client, "survivor", survivor)

    assert reclaimed == 5
    assert client.xpending(STREAM_NAME, CONSUMER_GROUP)["pending"] == 0, "reclaimed messages must be acked"
    assert survivor.windows[ts]["counts"]["item_viewed"] == 5, "reclaimed messages must be aggregated, not dropped"


def test_producer_events_are_flat_strings_in_range():
    for _ in range(300):
        event = producer.build_event()
        assert all(isinstance(v, str) for v in event.values()), "stream fields must be flat strings"
        float(event["ts"])
        if event["event_type"] == "order_placed":
            assert 5.0 <= float(event["revenue"]) <= 500.0
        if event["event_type"] == "cart_abandoned":
            assert 5.0 <= float(event["cart_value"]) <= 300.0
