# Real-Time Streaming Pipeline (Redis Streams demo)

[![Tests](https://github.com/rapidvind/real-time-streaming-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/rapidvind/real-time-streaming-pipeline/actions/workflows/tests.yml)

A locally-runnable streaming data pipeline: a simulated e-commerce event
producer feeds a Redis Stream, one or more consumers read it as a consumer
group and compute windowed aggregates + metrics, and a Streamlit dashboard
gives a live queryable view. It covers the fundamentals of
real-time/streaming engineering (consumer groups, offsets, lag, at-least-once
delivery, windowed aggregation) in a demo you can run locally in minutes.

## Why Redis Streams, not Kafka

Redis Streams supports consumer groups, per-consumer offsets/acknowledgement
(`XREADGROUP` / `XACK`), and pending-entry lists (`XPENDING` / `XCLAIM` /
`XAUTOCLAIM`) -- the same conceptual primitives as
Kafka (partitions -> consumer groups, offset lag, at-least-once delivery) --
while standing up as a single `docker-compose up`, with zero
Zookeeper/broker-cluster configuration. That makes it far faster to demo and
iterate on locally than a Kafka+ZK (or KRaft) stack, while still being a
real broker, unlike an in-process asyncio queue, which has no persistence, no
consumer groups, and nothing to show as "lag."

**No-Docker fallback** (documented, not built this iteration): swap the
`redis.Redis(...)` client construction in `config.py`-consuming scripts for
`fakeredis.FakeStrictRedis(...)`; the rest of the code (stream/group/window
logic) is unchanged since `fakeredis` implements the same Streams API surface.

## Architecture

```
                +-------------+
                |  producer   |  synthetic events (Faker)
                |  producer.py|  XADD -> events stream (MAXLEN ~ N)
                +------+------+
                       |
                       v
              +-----------------+
              |  Redis Stream    |   "events"
              |  (consumer group |
              |   "aggregators") |
              +---+----------+---+
                  |          |
          XREADGROUP      XREADGROUP
                  |          |
            +-----v----+ +---v------+
            | consumer | | consumer |   windowed aggregation
            | worker-1 | | worker-2 |   (tumbling, 10s, keyed on
            +----+-----+ +----+-----+    event-embedded ts)
                 |             |
                 +------+------+
                        |
        +---------------+----------------+
        |               |                |
        v               v                v
  aggregates       metrics hash      pipeline.db
  stream (XADD)   (throughput/lag)   (SQLite, queryable
        |                              history)
        v
+-------------------+
|   dashboard.py     |  Streamlit, auto-refresh 2s
|   (Streamlit)       |  throughput / lag / aggregates / raw feed
+-------------------+
```

Mermaid version (renders on GitHub):

```mermaid
flowchart LR
    P[producer.py] -- XADD --> S[(Redis Stream: events)]
    S -- XREADGROUP --> C1[consumer.py worker-1]
    S -- XREADGROUP --> C2[consumer.py worker-2]
    C1 -- XADD --> A[(Redis Stream: aggregates)]
    C2 -- XADD --> A
    C1 --> M[(Redis Hash: metrics)]
    C2 --> M
    C1 --> DB[(pipeline.db / SQLite)]
    C2 --> DB
    A --> D[dashboard.py / Streamlit]
    M --> D
    DB --> D
    S --> D
```

## Setup

```bash
# 1. Start Redis
docker-compose up -d

# 2. Create a virtualenv and install deps
python -m venv .venv
.venv\Scripts\activate        # Windows
# source .venv/bin/activate   # macOS/Linux
pip install -r requirements.txt

# 3. (optional) copy env config -- defaults work out of the box
copy .env.example .env
```

## Quick demo (one command)

With Redis running (`docker-compose up -d`) and dependencies installed:

```bash
python run_demo.py
```

This runs the real producer against real Redis for about a minute: it builds a
backlog, leaves part of it claimed-but-unacked by a simulated dead consumer,
starts a live consumer that reclaims those messages with `XAUTOCLAIM`, confirms
they were processed rather than dropped, and ends with a query against the
SQLite history, printing a readable transcript throughout.

## Run order (live, multi-terminal)

Open three (or four) terminals:

```bash
# Terminal 1 -- producer
python producer.py --rate 5

# Terminal 2 -- consumer
python consumer.py --consumer-name worker-1

# Terminal 3 (optional) -- a second consumer in the same group, to
# demonstrate consumer-group load balancing / lag recovery
python consumer.py --consumer-name worker-2

# Terminal 4 -- dashboard
streamlit run dashboard.py
```

Then open the URL Streamlit prints (default `http://localhost:8501`).

### CLI options

- `producer.py --rate <events/sec> --duration <seconds>` -- `--duration` omitted runs until Ctrl+C.
- `consumer.py --consumer-name <name> --db-path <path>` -- `--consumer-name` is required so multiple instances don't collide.

## Demo script (live walkthrough)

1. **Show the architecture diagram** above -- explain the Kafka-primitive mapping (partitions -> consumer groups; offsets -> stream IDs; `XACK` -> commit).
2. **Start Redis + producer**, `XLEN events` climbs with no consumer running -- open the dashboard and point at the "no active consumers / lag increasing" banner. This is the lag story with nothing consuming.
3. **Start one consumer.** Watch lag drop and the throughput chart come alive; the aggregate table starts populating every ~10s window.
4. **Start a second consumer** in the same group -- point out in the logs that each message only goes to one consumer (load balancing), not both.
5. **Kill one consumer** (Ctrl+C) mid-run. Show lag/pending rise in the dashboard for the surviving consumer's queue. Restart it (or let the survivor run `XAUTOCLAIM`, which happens automatically every 5s) and show pending messages get reclaimed and processed -- **zero data loss, at-least-once delivery**, backed by the pending-entries list.
6. **Open a SQLite browser / `sqlite3 pipeline.db`** and run an ad-hoc query, e.g.:
   ```sql
   SELECT consumer_name, COUNT(*) AS windows, SUM(revenue_total) AS revenue, AVG(error_rate) AS avg_error_rate
   FROM aggregate_windows
   GROUP BY consumer_name;
   ```
   -- shows "streaming feeds a queryable store," not just a live-only view.
7. **Let it run a few minutes** and point out `XLEN events` stays bounded (check with `redis-cli XLEN events`) thanks to `MAXLEN ~ N` trimming, even though the producer never stops.

## Edge cases handled

- **Redis unreachable**: producer/consumer/dashboard all catch `redis.exceptions.ConnectionError` and print/show an actionable message pointing at `docker-compose up -d` instead of a raw stack trace.
- **Consumer group already exists** on restart: `XGROUP CREATE ... MKSTREAM` wrapped in a try/except that swallows `BUSYGROUP` specifically.
- **Consumer crash mid-stream**: unacked messages sit in the group's pending-entries list; every consumer runs `XAUTOCLAIM` every 5s to reclaim anything idle >30s, so no message is silently dropped.
- **Zero consumers active**: dashboard checks each consumer's `last_seen` heartbeat in the `metrics` hash and shows an explicit warning banner instead of an empty/broken-looking UI.
- **Unbounded stream growth**: both `events` and `aggregates` streams are written with `XADD ... MAXLEN ~ 10000` (approximate trim).
- **Out-of-order / late arrivals**: windowing buckets on the event's embedded producer timestamp (`ts` field), not wall-clock arrival time; a window is only flushed once its end time is `WINDOW_GRACE_SECONDS` (3s) in the past, giving slightly-late messages time to land in the right bucket.
- **Revenue realism**: `order_placed.revenue` and `cart_abandoned.cart_value` are drawn from `[5, 500]` / `[5, 300]` so aggregate totals stay plausible.

## Tests

```bash
pip install -r requirements-dev.txt
pytest tests -v
```

The tests run against [fakeredis](https://github.com/cunla/fakeredis-py), an in-memory Redis, so they need no Docker. They cover: events bucketing by their embedded timestamp even when they arrive out of order; a flushed window landing in the aggregates stream, the snapshot hash and SQLite with correct counts, revenue and error rate; open windows staying open until the grace period passes; consumer-group creation being safe to repeat; a surviving consumer reclaiming, aggregating and acking messages a dead consumer left pending; and producer events being flat strings within their value ranges. CI runs them on every push.

## Files

| File | Purpose |
|---|---|
| `config.py` | env-driven config + shared constants |
| `producer.py` | synthetic event generator, `XADD` loop |
| `consumer.py` | consumer-group reader, windowing, metrics, SQLite writer |
| `db.py` | SQLite schema + insert/query helpers |
| `dashboard.py` | Streamlit live dashboard |
| `run_demo.py` | bounded one-command demo of the whole pipeline (~50s) |
| `docker-compose.yml` | single Redis service |
| `.env.example` | config template |
| `tests/test_pipeline.py` | tests (fakeredis, no Docker needed) |
| `requirements-dev.txt` | runtime + test dependencies |

## Out of scope (this iteration)

Real Kafka/cloud broker, multi-node/K8s deployment, exactly-once semantics,
schema registry, auth/security hardening, any LLM step.
