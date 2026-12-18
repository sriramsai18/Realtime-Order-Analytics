#!/usr/bin/env python3
"""
Reconciliation test: compares the producer ledger against Postgres and Delta.
Reports duplicates, missing, unexpected and amount-mismatched rows. Exit code 1 on failure.
"""
import argparse, csv, json, os, shutil, subprocess, sys, time
from decimal import Decimal
import psycopg2
from deltalake import DeltaTable


def load_dotenv(path=".env"):
    """Minimal .env reader so POSTGRES_* / POSTGRES_HOST_PORT are picked up automatically."""
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


def copy_delta(delta_path):
    """The Delta table lives in a Docker volume; copy it to the host so it can be read here."""
    root = os.path.dirname(delta_path.rstrip("/\\"))          # e.g. data/delta
    shutil.rmtree(root, ignore_errors=True)
    os.makedirs(os.path.dirname(root) or ".", exist_ok=True)
    print(f"Copying Delta table from the spark container to {root} ...")
    subprocess.run(["docker", "cp", "spark:/data/delta", root], check=True)


def load_ledger(d):
    expected, too_late = {}, set()
    with open(os.path.join(d, "ids.csv")) as f:
        for r in csv.DictReader(f):
            expected[r["order_id"]] = Decimal(r["amount"])
            if r["too_late"] == "1":
                too_late.add(r["order_id"])
    meta = json.load(open(os.path.join(d, "ledger.json")))
    return expected, too_late, meta


def pg_fetch(dsn):
    with psycopg2.connect(dsn) as c, c.cursor() as cur:
        cur.execute("SELECT order_id, amount FROM orders")
        return [(r[0], Decimal(r[1])) for r in cur.fetchall()]


def wait_for_drain(dsn, timeout=180, stable_for=10):
    last, since, start = -1, time.time(), time.time()
    while time.time() - start < timeout:
        with psycopg2.connect(dsn) as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM orders")
            n = cur.fetchone()[0]
        if n != last:
            last, since = n, time.time()
        elif time.time() - since >= stable_for:
            return
        time.sleep(2)


def check(name, rows, expected, too_late):
    ids = [r[0] for r in rows]
    s = set(ids)
    must = set(expected) - too_late
    missing = must - s
    unexpected = s - set(expected)
    mismatched = sum(1 for oid, amt in rows if oid in expected and amt != expected[oid])
    dups = len(ids) - len(s)
    ok = dups == 0 and not missing and not unexpected and mismatched == 0
    print(f"\n[{name}]")
    print(f"  rows                         : {len(ids)}")
    print(f"  duplicate rows               : {dups}")
    print(f"  missing (excl. too-late)     : {len(missing)}")
    print(f"  unexpected ids               : {len(unexpected)}")
    print(f"  amount mismatches            : {mismatched}")
    print(f"  too-late events accepted     : {len(s & too_late)} of {len(too_late)}")
    print(f"  => {'PASS' if ok else 'FAIL'}")
    return ok, s


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ledger-dir", default="data/ledger")
    ap.add_argument("--delta-path", default="data/delta/orders")
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--copy-delta", action="store_true",
                    help="docker cp the Delta table out of the spark container first")
    a = ap.parse_args()

    load_dotenv()
    dsn = os.getenv("PGDSN") or (
        f"host=localhost port={os.getenv('POSTGRES_HOST_PORT','5432')} dbname={os.getenv('POSTGRES_DB','orders_db')} "
        f"user={os.getenv('POSTGRES_USER','orders')} password={os.getenv('POSTGRES_PASSWORD','orders_pw')}")

    expected, too_late, meta = load_ledger(a.ledger_dir)
    print("Producer ledger:", json.dumps(meta))
    if not a.no_wait:
        print("Waiting for pipeline to drain...")
        wait_for_drain(dsn)
    if a.copy_delta:
        copy_delta(a.delta_path)

    ok_pg, pg_ids = check("PostgreSQL", pg_fetch(dsn), expected, too_late)

    tbl = DeltaTable(a.delta_path).to_pyarrow_table(columns=["order_id", "amount"])
    d_rows = [(o, Decimal(str(round(x, 2)))) for o, x in zip(tbl["order_id"].to_pylist(), tbl["amount"].to_pylist())]
    ok_dl, dl_ids = check("Delta Lake", d_rows, expected, too_late)

    same = pg_ids == dl_ids
    print(f"\nPostgres vs Delta id sets identical: {same}")
    print(f"Duplicates injected by producer: {meta['duplicates_sent']}  ->  duplicates in sinks: 0 expected")
    sys.exit(0 if (ok_pg and ok_dl and same) else 1)


if __name__ == "__main__":
    main()
