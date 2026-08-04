"""
Synthetic e-commerce event producer.

Generates fake events (order_placed, payment_failed, item_viewed,
cart_abandoned) with Faker and XADDs them to a Redis Stream, at a
configurable rate with jitter so the traffic pattern looks "real".

Usage:
    python producer.py --rate 5 --duration 60
    python producer.py                         # runs at default rate, forever
"""
import argparse
import random
import sys
import time

import redis
from faker import Faker

from config import EVENTS_PER_SEC, REDIS_DB, REDIS_HOST, REDIS_PORT, STREAM_MAXLEN, STREAM_NAME

fake = Faker()

# Weighted event-type mix -- order_placed/item_viewed dominate, payment_failed
# is a minority "error" class so the dashboard's error-rate metric is meaningful.
EVENT_TYPES = [
    ("item_viewed", 0.55),
    ("order_placed", 0.25),
    ("payment_failed", 0.08),
    ("cart_abandoned", 0.12),
]


def make_connection() -> redis.Redis:
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)


def pick_event_type() -> str:
    types, weights = zip(*EVENT_TYPES)
    return random.choices(types, weights=weights, k=1)[0]


def build_event() -> dict:
    """Build one synthetic event as a flat dict of strings (Redis stream fields
    must be bytes/str/int/float -- no nested structures)."""
    event_type = pick_event_type()
    now = time.time()

    event = {
        "event_type": event_type,
        "ts": f"{now:.6f}",  # producer-embedded timestamp; windowing keys off this
        "user_id": str(fake.random_int(min=1000, max=9999)),
        "order_id": fake.uuid4(),
    }

    if event_type == "order_placed":
        # Clamp to a realistic positive range so dashboard revenue looks sane.
        revenue = round(random.uniform(5.0, 500.0), 2)
        event["revenue"] = str(revenue)
    elif event_type == "payment_failed":
        event["reason"] = random.choice(
            ["card_declined", "insufficient_funds", "gateway_timeout", "fraud_flag"]
        )
    elif event_type == "item_viewed":
        event["item_id"] = str(fake.random_int(min=1, max=500))
    elif event_type == "cart_abandoned":
        event["cart_value"] = str(round(random.uniform(5.0, 300.0), 2))

    return event


def run(rate: float, duration: float | None) -> None:
    try:
        client = make_connection()
        client.ping()
    except redis.exceptions.ConnectionError:
        print(
            "ERROR: could not connect to Redis at "
            f"{REDIS_HOST}:{REDIS_PORT}. Is it running?\n"
            "  -> start it with: docker-compose up -d\n",
            file=sys.stderr,
        )
        sys.exit(1)

    interval = 1.0 / rate if rate > 0 else 1.0
    start = time.time()
    sent = 0

    print(f"Producing to stream '{STREAM_NAME}' at ~{rate} events/sec"
          f"{f' for {duration}s' if duration else ' (Ctrl+C to stop)'}...")

    try:
        while True:
            if duration is not None and (time.time() - start) >= duration:
                break

            event = build_event()
            # Approximate trimming (~ prefix) keeps this O(1)-ish instead of an
            # exact trim, which is fine for a demo and avoids unbounded growth.
            client.xadd(STREAM_NAME, event, maxlen=STREAM_MAXLEN, approximate=True)
            sent += 1

            # Jitter around the target interval so traffic doesn't look robotic.
            jitter = random.uniform(-0.3, 0.3) * interval
            time.sleep(max(0.0, interval + jitter))
    except KeyboardInterrupt:
        pass
    finally:
        elapsed = time.time() - start
        print(f"Stopped. Sent {sent} events in {elapsed:.1f}s "
              f"(~{sent / elapsed if elapsed else 0:.2f}/sec).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Synthetic event producer for the streaming pipeline demo.")
    parser.add_argument("--rate", type=float, default=EVENTS_PER_SEC, help="target events/sec (default from .env)")
    parser.add_argument("--duration", type=float, default=None, help="seconds to run; omit to run until Ctrl+C")
    args = parser.parse_args()
    run(args.rate, args.duration)
