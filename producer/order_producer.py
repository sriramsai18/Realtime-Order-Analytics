#!/usr/bin/env python3
"""
Order event generator.
Sends N events/sec to Kafka, deliberately injecting:
  - duplicates       (same order_id re-published a few seconds later)
  - late events      (event_time in the past, but within the Spark watermark)
  - too-late events  (older than the watermark; Spark may legitimately drop them)
Writes a ledger (ids.csv + ledger.json) that tests/reconcile.py compares against the sinks.
"""
import argparse, csv, heapq, itertools, json, random, time, uuid
from pathlib import Path
from confluent_kafka import Producer

CATS = ["electronics", "fashion", "home", "grocery", "books"]
CAT_W = [0.20, 0.25, 0.20, 0.25, 0.10]
PRICE = {"electronics": (2000, 60000), "fashion": (400, 6000), "home": (500, 15000),
         "grocery": (80, 2500), "books": (150, 1500)}


def build_event(now, a):
    cat = random.choices(CATS, CAT_W)[0]
    lo, hi = PRICE[cat]
    qty = random.choices([1, 2, 3, 4], [70, 20, 7, 3])[0]
    too_late = random.random() < a.too_late_rate
    late = (not too_late) and random.random() < a.late_rate
    delay = a.too_late_sec if too_late else (random.uniform(30, a.late_max_sec) if late else 0)
    ev = {
        "order_id": str(uuid.uuid4()),
        "customer_id": f"C{random.randint(1, 50000)}",
        "product_id": f"P{random.randint(1, 2000)}",
        "category": cat,
        "quantity": qty,
        "amount": round(random.uniform(lo, hi) * qty, 2),
        "currency": "INR",
        "status": random.choices(["PLACED", "CANCELLED"], [95, 5])[0],
        "event_ms": int((now - delay) * 1000),   # business time (can be old)
        "produced_ms": int(now * 1000),          # real send time (for latency)
    }
    return ev, too_late, late


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="orders")
    p.add_argument("--rate", type=int, default=500, help="events/sec (before duplicates)")
    p.add_argument("--duration", type=int, default=60, help="seconds")
    p.add_argument("--dup-rate", type=float, default=0.03)
    p.add_argument("--late-rate", type=float, default=0.05)
    p.add_argument("--late-max-sec", type=int, default=300)
    p.add_argument("--too-late-rate", type=float, default=0.002)
    p.add_argument("--too-late-sec", type=int, default=1200)
    p.add_argument("--drop-after", type=int, default=0, help="simulate revenue drop after N sec (0=off)")
    p.add_argument("--drop-factor", type=float, default=0.3, help="rate multiplier during drop")
    p.add_argument("--drop-duration", type=int, default=60)
    p.add_argument("--ledger-dir", default="data/ledger")
    a = p.parse_args()

    stats = {"errors": 0}

    def on_delivery(err, _msg):
        if err:
            stats["errors"] += 1

    prod = Producer({
        "bootstrap.servers": a.bootstrap,
        "linger.ms": 5,
        "batch.size": 131072,
        "compression.type": "lz4",
        "enable.idempotence": True,
        "acks": "all",
    })

    ledger = {}          # order_id -> (amount, too_late)
    heap, counter = [], itertools.count()
    n_msgs = n_dups = n_late = n_too_late = 0

    def send(ev):
        nonlocal n_msgs
        while True:
            try:
                prod.produce(a.topic, key=ev["order_id"], value=json.dumps(ev), on_delivery=on_delivery)
                break
            except BufferError:
                prod.poll(0.1)
        n_msgs += 1

    TICK = 0.05
    t0 = time.monotonic()
    tick, carry = 0, 0.0
    while True:
        elapsed = time.monotonic() - t0
        if elapsed >= a.duration:
            break
        dropping = a.drop_after and a.drop_after <= elapsed < a.drop_after + a.drop_duration
        carry += a.rate * (a.drop_factor if dropping else 1.0) * TICK
        n, carry = int(carry), carry - int(carry)
        now = time.time()
        for _ in range(n):
            ev, too_late, late = build_event(now, a)
            ledger[ev["order_id"]] = (ev["amount"], too_late)
            n_late += late
            n_too_late += too_late
            send(ev)
            if random.random() < a.dup_rate:
                heapq.heappush(heap, (now + random.uniform(0.5, 10), next(counter), ev))
        while heap and heap[0][0] <= now:       # re-publish identical payloads
            send(heapq.heappop(heap)[2])
            n_dups += 1
        prod.poll(0)
        tick += 1
        sleep = t0 + tick * TICK - time.monotonic()
        if sleep > 0:
            time.sleep(sleep)

    while heap:                                  # flush pending duplicates
        send(heapq.heappop(heap)[2])
        n_dups += 1
    prod.flush(30)
    wall = time.monotonic() - t0

    out = Path(a.ledger_dir)
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "ids.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "amount", "too_late"])
        for oid, (amt, tl) in ledger.items():
            w.writerow([oid, f"{amt:.2f}", int(tl)])
    summary = {
        "messages_sent": n_msgs, "unique_orders": len(ledger),
        "duplicates_sent": n_dups, "late_events_within_watermark": n_late,
        "too_late_events": n_too_late, "delivery_errors": stats["errors"],
        "duration_sec": round(wall, 1), "achieved_msgs_per_sec": round(n_msgs / wall, 1),
    }
    (out / "ledger.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
