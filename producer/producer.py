import argparse
import json
import os
import random
import time
import uuid
from collections import Counter, deque
from datetime import datetime, timedelta, timezone

CATEGORIES = ["electronics", "clothing", "home", "beauty", "sports", "books", "toys"]

DUP_RATE = 0.03
LATE_RATE = 0.05
NULL_RATE = 0.02
MALFORMED_RATE = 0.02


def now_utc():
    return datetime.now(timezone.utc)


def new_order(rng):
    return {
        "order_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "user_id": f"U{rng.randint(1, 10000):05d}",
        "category": rng.choice(CATEGORIES),
        "amount": round(rng.lognormvariate(3.5, 0.8), 2),
        "timestamp": now_utc().isoformat(),
    }


def malformed_payload(rng, order):
    kind = rng.choice(["truncated", "bad_type", "negative", "missing_id"])
    if kind == "truncated":
        return json.dumps(order)[: rng.randint(10, 30)]
    bad = dict(order)
    if kind == "bad_type":
        bad["amount"] = "N/A"
    elif kind == "negative":
        bad["amount"] = -abs(bad["amount"])
    else:
        del bad["order_id"]
    return json.dumps(bad)


def next_event(rng, recent):
    if recent and rng.random() < DUP_RATE:
        dup = rng.choice(recent)
        return dup["order_id"], json.dumps(dup), "duplicate"

    order = new_order(rng)
    r = rng.random()
    if r < LATE_RATE:
        late_ts = now_utc() - timedelta(minutes=rng.randint(5, 60))
        order["timestamp"] = late_ts.isoformat()
        recent.append(dict(order))
        return order["order_id"], json.dumps(order), "late"
    if r < LATE_RATE + NULL_RATE:
        order[rng.choice(["user_id", "category", "amount"])] = None
        return order["order_id"], json.dumps(order), "null_field"
    if r < LATE_RATE + NULL_RATE + MALFORMED_RATE:
        return order["order_id"], malformed_payload(rng, order), "malformed"

    recent.append(dict(order))
    return order["order_id"], json.dumps(order), "valid"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--total", type=int, default=int(os.getenv("TOTAL_EVENTS", "0")))
    ap.add_argument("--rate", type=float, default=float(os.getenv("EVENTS_PER_SEC", "200")))
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    recent = deque(maxlen=500)
    counts = Counter()

    producer = None
    topic = os.getenv("TOPIC", "orders.raw")
    if not args.dry_run:
        from confluent_kafka import Producer
        producer = Producer({
            "bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS", "localhost:19092"),
            "linger.ms": 20,
            "compression.type": "lz4",
        })

    start = time.time()
    sent = 0
    try:
        while args.total == 0 or sent < args.total:
            key, payload, kind = next_event(rng, recent)
            counts[kind] += 1
            if producer:
                producer.produce(topic, key=key, value=payload)
                producer.poll(0)
            sent += 1

            if not args.dry_run:
                ahead = (sent / args.rate) - (time.time() - start)
                if ahead > 0:
                    time.sleep(ahead)
                if sent % 1000 == 0:
                    print(f"sent={sent} rate={sent / (time.time() - start):.0f}/s", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush(10)
        print("\nEvent mix:")
        for k, v in counts.most_common():
            print(f"  {k:<11} {v:>7}  ({v / max(sent, 1):.1%})")
        print(f"total={sent} in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
