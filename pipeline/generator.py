"""Produce synthetic order events to Kafka.

Events are picked from a fixed pool of order ids, so re-running the generator
produces status updates for orders that already exist. A share of events is
re-sent verbatim (duplicates) and a small share is malformed (bad JSON or no
order_id). With --bad-batch, extra events with a negative amount and no
customer are added so the write-audit-publish gate has something to block.

    python -m pipeline.generator --events 5000
    python -m pipeline.generator --events 500 --bad-batch
"""

import argparse
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from pipeline import config

STATUSES = ["created", "paid", "shipped", "delivered", "cancelled"]
CURRENCIES = ["USD", "EUR", "GBP"]


def order_attributes(order_num: int) -> dict:
    """Stable per-order fields, so every event for an order agrees on them."""
    rng = random.Random(order_num)
    return {
        "order_id": f"ORD-{order_num:07d}",
        "customer_id": f"CUST-{rng.randint(1, 5000):05d}",
        "amount": round(rng.uniform(5, 2_000), 2),
        "currency": rng.choice(CURRENCIES),
    }


def make_event(order_num: int, now: datetime, rng: random.Random) -> dict:
    event = order_attributes(order_num)
    event["event_id"] = str(uuid.uuid4())
    event["status"] = rng.choice(STATUSES)
    event["event_time"] = (now - timedelta(seconds=rng.randint(0, 3600))).isoformat()
    return event


def generate(events: int, orders: int, duplicate_rate: float, invalid_rate: float,
             bad_batch: bool, seed: int | None) -> list[bytes]:
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    records: list[bytes] = []
    counts = {"valid": 0, "duplicate": 0, "invalid": 0, "bad": 0}

    for _ in range(events):
        roll = rng.random()
        if roll < invalid_rate:
            counts["invalid"] += 1
            if rng.random() < 0.5:
                records.append(b'{"order_id": "ORD-trunc')  # truncated JSON
            else:
                event = make_event(rng.randrange(orders), now, rng)
                event.pop("order_id")
                records.append(json.dumps(event).encode())
            continue

        event = make_event(rng.randrange(orders), now, rng)
        records.append(json.dumps(event).encode())
        counts["valid"] += 1
        if rng.random() < duplicate_rate:
            records.append(json.dumps(event).encode())  # same event delivered twice
            counts["duplicate"] += 1

    if bad_batch:
        for _ in range(max(1, events // 50)):
            event = make_event(rng.randrange(orders), now, rng)
            event["amount"] = -round(rng.uniform(1, 100), 2)
            event["customer_id"] = None
            records.append(json.dumps(event).encode())
            counts["bad"] += 1

    rng.shuffle(records)
    print(f"generated {len(records)} records: {counts}")
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--events", type=int, default=5_000)
    parser.add_argument("--orders", type=int, default=2_000, help="size of the order id pool")
    parser.add_argument("--duplicate-rate", type=float, default=0.05)
    parser.add_argument("--invalid-rate", type=float, default=0.01)
    parser.add_argument("--bad-batch", action="store_true",
                        help="add rule-breaking rows (negative amount, null customer)")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()

    records = generate(args.events, args.orders, args.duplicate_rate, args.invalid_rate,
                       args.bad_batch, args.seed)

    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, linger_ms=20)
    for value in records:
        producer.send(config.KAFKA_TOPIC, value=value)
    producer.flush()
    producer.close()
    print(f"sent to topic '{config.KAFKA_TOPIC}' at {config.KAFKA_BOOTSTRAP}")


if __name__ == "__main__":
    main()
