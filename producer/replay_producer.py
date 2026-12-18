#!/usr/bin/env python3
"""
Replays a real e-commerce CSV into Kafka with current timestamps.
Defaults match the UCI "Online Retail II" CSV columns; override with the --*-col flags.
Also writes the same ledger files as order_producer.py, so tests/reconcile.py works.
(No duplicates/late events are injected here; use order_producer.py for those tests.)
"""
import argparse, csv, json, time
from pathlib import Path
from confluent_kafka import Producer


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--csv", required=True)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="orders")
    p.add_argument("--rate", type=int, default=200, help="events/sec")
    p.add_argument("--max-rows", type=int, default=100000)
    p.add_argument("--invoice-col", default="Invoice")
    p.add_argument("--product-col", default="StockCode")
    p.add_argument("--customer-col", default="Customer ID")
    p.add_argument("--qty-col", default="Quantity")
    p.add_argument("--price-col", default="Price")
    p.add_argument("--category-col", default="Country")
    p.add_argument("--currency", default="GBP")
    p.add_argument("--ledger-dir", default="data/ledger")
    a = p.parse_args()

    prod = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 5,
                     "enable.idempotence": True, "acks": "all"})
    ledger, sent = {}, 0
    t0 = time.monotonic()

    with open(a.csv, newline="", encoding="utf-8-sig") as f:
        for i, r in enumerate(csv.DictReader(f)):
            if sent >= a.max_rows:
                break
            try:
                qty, price = int(r[a.qty_col]), float(r[a.price_col])
            except (ValueError, KeyError):
                continue
            if qty <= 0 or price <= 0 or not r.get(a.customer_col):
                continue                      # skip returns / bad rows
            now = time.time()
            ev = {
                "order_id": f"{r[a.invoice_col]}-{i}",
                "customer_id": r[a.customer_col],
                "product_id": r[a.product_col],
                "category": r.get(a.category_col, "unknown"),
                "quantity": qty,
                "amount": round(qty * price, 2),
                "currency": a.currency,
                "status": "PLACED",
                "event_ms": int(now * 1000),
                "produced_ms": int(now * 1000),
            }
            while True:
                try:
                    prod.produce(a.topic, key=ev["order_id"], value=json.dumps(ev))
                    break
                except BufferError:
                    prod.poll(0.1)
            ledger[ev["order_id"]] = ev["amount"]
            sent += 1
            prod.poll(0)
            sleep = t0 + sent / a.rate - time.monotonic()   # pace to --rate
            if sleep > 0:
                time.sleep(sleep)

    prod.flush(30)
    out = Path(a.ledger_dir)
    out.mkdir(parents=True, exist_ok=True)
    with open(out / "ids.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["order_id", "amount", "too_late"])
        for oid, amt in ledger.items():
            w.writerow([oid, f"{amt:.2f}", 0])
    (out / "ledger.json").write_text(json.dumps(
        {"messages_sent": sent, "unique_orders": len(ledger), "duplicates_sent": 0}, indent=2))
    print(f"Replayed {sent} real rows")


if __name__ == "__main__":
    main()
