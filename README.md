# Real-Time Order Analytics
**Kafka → Spark Structured Streaming → Delta Lake + PostgreSQL → Grafana (and Power BI)**

Daily sales reports surface revenue drops too late. This pipeline streams order events,
removes duplicates, handles late arrivals, and exposes per-minute revenue, drop detection and
end-to-end latency to a live Grafana dashboard (and optionally Power BI).

```
producer ──► Kafka (orders, 3 partitions) ──► Spark Structured Streaming
                                              │  watermark + dropDuplicatesWithinWatermark
                                              ├─► Delta Lake  (transactional append, txnAppId/txnVersion)
                                              └─► PostgreSQL  (INSERT … ON CONFLICT DO NOTHING)
                                                       └─► SQL views ──► Grafana (provisioned) / Power BI
```

## Measured results
Single-node Docker Desktop on a laptop: Intel i7-13620H, 16 GB RAM (Docker given 16 CPUs / ~7.6 GB;
the Spark job itself runs `local[4]`). Synthetic producer, 2-minute runs, ~3% injected duplicates,
~5% late events. Latency = producer send time → row committed in PostgreSQL. 

| Run | Orders/sec | p50 | p95 | p99 |
|---|---|---|---|---|
| 1,000/sec run 1, whole run (includes warm-up) | ~1,000 | 2.88 s | 9.06 s | 13.29 s |
| 1,000/sec run 1, steady state (rows produced after the first 60 s) | ~1,000 | 2.64 s | **3.49 s** | n/a |
| 1,000/sec run 2 (Grafana open), whole run | ~1,030 | 2.76 s | 10.07 s | 14.71 s |
| 1,000/sec run 2 (Grafana open), steady state | ~1,030 | 2.65 s | **4.27 s** | 4.81 s |
| 500/sec, whole run | ~500 | 2.63 s | 7.60 s | 11.48 s |

The first minute is slower (JVM start, first Delta writes), which is why both figures are shown.
Always quote the method with the number. Rates above 1,000/sec were not tested.

Run 2 was repeated with the Grafana dashboard open (10 s refresh, querying the same PostgreSQL), so part of the
small difference to run 1 may be dashboard load; run-to-run variation was not separated from that. Quote the range
(3.5–4.3 s steady-state p95), not the best run.

| Reconciliation (`tests/reconcile.py`) | 1,000/sec run 1 | 1,000/sec run 2 (Grafana open) | 500/sec run with Spark restart mid-run |
|---|---|---|---|
| Unique orders sent | 120,000 | 120,000 | 60,000 |
| Duplicate messages injected | 3,532 | 3,534 | 1,737 |
| Late events (inside watermark) | 5,987 | 6,097 | 3,028 |
| Too-late events (older than watermark) | 234 (16 accepted) | 222 (20 accepted) | 116 (5 accepted) |
| Rows in PostgreSQL / Delta | 119,782 / 119,782 | 119,798 / 119,798 | 59,889 / 59,889 |
| Duplicate rows, missing orders, amount mismatches | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| PostgreSQL and Delta id sets identical | yes | yes | yes |

Rows = unique orders − too-late events + the few too-late events that arrived before the watermark advanced.
That is the designed trade-off of watermarking, not data loss.

Caveat: the producer clock (host) and PostgreSQL clock (Docker VM) are different clocks on one
machine, so latency is accurate to roughly their drift.

## Project structure
```
realtime-order-analytics/
├── README.md
├── docker-compose.yml        Kafka, Postgres, Spark, Grafana
├── .env.example
├── .gitignore
├── requirements.txt
├── producer/
│   ├── order_producer.py     synthetic orders + injected duplicates / late events
│   └── replay_producer.py    optional: replay a real CSV with fresh timestamps
├── spark/
│   └── streaming_job.py      the streaming job
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/postgres.yml     PostgreSQL datasource (uid orders-pg)
│   │   └── dashboards/dashboards.yml    loads grafana/dashboards/*.json
│   └── dashboards/order-analytics.json  the dashboard (KPIs + trends)
├── sql/
│   ├── init.sql              tables + views for the dashboards
│   └── metrics.sql           whole-run + steady-state latency, throughput
└── tests/
    └── reconcile.py          duplicate / missing / mismatch checks vs the producer ledger
```
`data/` (producer ledger, local Delta copy) is created at runtime. The Spark job's Delta table and
checkpoint live in a Docker named volume (`spark-data`).

## 1. Where does the data come from?
Nothing to download. `producer/order_producer.py` generates synthetic orders and deliberately injects
duplicates, late events and too-late events, and writes a ledger of every order ID it sent, so
`tests/reconcile.py` can compare both sinks against ground truth. Optionally
`producer/replay_producer.py` replays a public CSV (section 9).

## 2. Prerequisites
- Docker Desktop (Windows/macOS) or Docker Engine + compose plugin, **at least 4 CPUs and 6 GB RAM**
  allocated to Docker. On Windows, Docker Desktop must show "Engine running" (Linux containers, WSL 2).
- Python 3.10+ (producer and reconciliation only)
- Power BI Desktop (Windows) for the dashboard
- Free ports: 9092, 5432 (or set `POSTGRES_HOST_PORT`), 4040, 3000 (Grafana)

## 3. Run locally
```bash
cp .env.example .env                 # PowerShell: copy .env.example .env
# If a local PostgreSQL already uses 5432, set POSTGRES_HOST_PORT=5433 in .env
docker compose up -d
docker compose logs -f spark         # wait for "Streaming started" (first start downloads
                                     # Spark packages, 1-3 min). Ctrl+C leaves Spark running.

python -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```
You should see `[batch N] rows=... count=... delta=... stage=... upsert=...` lines once data flows.

## 4. Generate traffic
```bash
python producer/order_producer.py --rate 1000 --duration 120 --dup-rate 0.03 --late-rate 0.05
```
Simulate a revenue drop (rate falls to 30% from t=60 s for 60 s):
```bash
python producer/order_producer.py --rate 500 --duration 180 --drop-after 60 --drop-factor 0.3
```
Spark UI: http://localhost:4040. The producer's `achieved_msgs_per_sec` is the real rate; use it, not `--rate`.
A single Python process may not reach very high rates. That is a limit of the test harness, not the pipeline.

## 5. Measure throughput and latency
Start from a clean state, run once, then query:
```bash
docker compose down -v && rm -rf data && docker compose up -d       # PowerShell: Remove-Item -Recurse -Force data
docker compose logs -f spark                                       # wait for "Streaming started", Ctrl+C
python producer/order_producer.py --rate 1000 --duration 120
docker compose exec postgres psql -U orders -d orders_db -f /sql/metrics.sql
```
`metrics.sql` prints whole-run and steady-state (after 60 s) p50/p95/p99, sink throughput and p95 per minute.
A rate is sustainable if p95 per minute stays flat after the first minute and all rows arrive soon after the
producer finishes. If p95 climbs minute after minute, lower the rate.

`falling behind` warnings in the Spark log are expected (a batch takes longer than the 1 s trigger);
judge by the latency trend, not by the warnings.

## 6. Duplicate / late-data reconciliation test
Always reconcile **one clean run only** (reset first, no warm-up runs, no earlier runs in the database):
```bash
docker compose down -v && rm -rf data && docker compose up -d
# wait for "Streaming started", then:
python producer/order_producer.py --rate 1000 --duration 120 --dup-rate 0.05 --late-rate 0.10
python tests/reconcile.py --copy-delta
```
`--copy-delta` waits for the pipeline to drain, copies the Delta table out of the Spark container
(`docker cp spark:/data/delta data/delta`), then checks PostgreSQL and Delta for duplicate rows, missing orders,
unexpected orders and amount mismatches. Exit code 0 = PASS. The script reads `.env`, including
`POSTGRES_HOST_PORT`. Alternatively set `PGDSN`.

**Crash-recovery test** (proves the idempotent writes): start a 120 s producer run and, about 40 s in,
run `docker compose restart spark` in a second terminal. When the producer has finished and the
`[batch ...]` lines in `docker compose logs spark` have stopped, run `python tests/reconcile.py --copy-delta`.
Pass = 0 duplicates, 0 missing.

Events older than the watermark (`--too-late-sec`, default 20 min vs a 10 min watermark) are reported separately
and are not counted as missing.

## 7. Live dashboard (Grafana, provisioned as code)
`docker compose up -d` also starts Grafana with the PostgreSQL datasource and the dashboard already loaded
(`grafana/provisioning/` + `grafana/dashboards/order-analytics.json`). No clicking needed:

1. Open http://localhost:3000 and sign in with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env`
   (default `admin` / `admin`; change it on any shared machine).
2. The home page is **Real-Time Order Analytics** (folder *Order Analytics*). Default range: last 15 minutes,
   auto-refresh every 10 s. Start a producer (section 4) and the panels fill in. To look at an earlier run,
   widen the time range (top right); the live KPI tiles always show the last 60 s / 5 min.

| Panel | What it shows |
|---|---|
| Orders / sec | Rows landed in PostgreSQL per second, last 60 s |
| p50 / p95 / p99 latency | Producer send → PostgreSQL commit, last 60 s (p95 tile turns orange > 5 s, red > 15 s) |
| Data freshness | Seconds since the newest order landed (stuck-pipeline detector) |
| Revenue-drop status | OK / DROP: last completed minute vs the average of the *active* minutes (≥100 orders) in the 15 minutes before it (DROP below 70%; OK until 3 active minutes of history exist) |
| Revenue, last 5 min · Last minute vs baseline | Business KPIs in INR and as % vs baseline |
| Avg order value · Orders in range · Cancel rate · Late events handled | KPIs for the selected time range |
| Orders / sec, Latency percentiles | Trends per 10 s bucket |
| Revenue per minute vs baseline, Revenue by category | Per-minute revenue (late events land in their event-time minute), stacked by category |
| Revenue by category, Revenue-drop minutes | Range totals and a list of minutes that breached the drop rule |

To demo the drop detection: `python producer/order_producer.py --rate 500 --duration 420 --drop-after 240 --drop-factor 0.3 --drop-duration 90`.

How the drop rule works (`revenue_trend` in `sql/init.sql`): the baseline averages only minutes with at least 100 orders and
is trusted after 3 such minutes. So the first ~3 minutes of a run show "no baseline", stray late events in otherwise idle
minutes are ignored, and a full minute below 70% of normal is flagged. After a run ends, the quiet minutes are flagged for
roughly 12 minutes, until fewer than 3 active minutes remain in the window. The two constants (100 orders, 3 minutes) are in the view.

If you already have a database from an older version of this repo, apply the updated views without a reset (init scripts only
run automatically on first start): `docker compose exec -T postgres psql -U orders -d orders_db -f /sql/init.sql`.

The dashboard JSON is the source of truth. You can edit panels in the UI; to keep changes, use *Share → Export → Save to
file* and overwrite `grafana/dashboards/order-analytics.json` (Grafana re-reads it every 30 s).
The panels query the tables/views in `sql/init.sql` read-only, so Grafana adds no load to the streaming job beyond its queries.

## 8. Optional: Power BI dashboard
1. Get Data → PostgreSQL database → Server `localhost:5432` (or your `POSTGRES_HOST_PORT`), Database `orders_db`,
   credentials from `.env` → **DirectQuery**.
2. Select the views `revenue_trend`, `revenue_per_minute`, `latency_per_minute`.
   If asked for a driver, install Npgsql (offered in the connection dialog).
3. Build the report:
   - Line chart: `revenue_trend[minute]` vs `revenue` and `baseline_15m`
   - Card/KPI: revenue and orders for the latest *completed* minute (Top N filter on `minute`)
   - Red marker / conditional formatting where `is_drop = TRUE`
   - Stacked column: `revenue_per_minute` by `category`
   - Line chart: `latency_per_minute[p95_sec]`
4. Format → Page refresh → on, 5 seconds (Desktop). In the Power BI Service the minimum interval depends on licence/capacity.
5. Save the `.pbix` in the project folder (optional) and take screenshots for your portfolio.

## 9. Optional: replay a real dataset
Download a public CSV yourself (e.g. UCI Online Retail II converted to CSV), save as `data/raw/online_retail_II.csv`:
```bash
python producer/replay_producer.py --csv data/raw/online_retail_II.csv --rate 300
```
Timestamps are replaced with the current time (otherwise the watermark drops old rows). For other datasets set
`--qty-col`, `--price-col`, `--customer-col`, `--product-col`, `--invoice-col`, `--category-col`.
No duplicates or late events are injected; use `order_producer.py` for the reconciliation test.

## 10. Hosting

### Option A: single VM (cheapest, same compose file)
Ubuntu VM with 4 vCPU / 8 GB RAM (AWS EC2, Azure VM, DigitalOcean, Hetzner):
```bash
curl -fsSL https://get.docker.com | sh
git clone <your-repo> && cd realtime-order-analytics
cp .env.example .env && nano .env        # CHANGE POSTGRES_PASSWORD
docker compose up -d
```
- Ports are bound to `127.0.0.1`, so nothing is exposed publicly. Keep it that way.
- Run the producer on the VM (`pip install -r requirements.txt && python producer/...`).
- Grafana on the VM from your laptop via SSH tunnel: `ssh -L 3000:localhost:3000 user@<vm-ip>`, then open http://localhost:3000.
  Set a strong `GRAFANA_ADMIN_PASSWORD` in `.env` first.
- To share a read-only live demo, put a TLS reverse proxy (e.g. Caddy) in front of port 3000 and add
  `GF_AUTH_ANONYMOUS_ENABLED=true` and `GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer` to the grafana service. Only do this on a throwaway demo VM.
- Power BI Desktop from your laptop via an SSH tunnel: `ssh -L 5432:localhost:5432 user@<vm-ip>`.
- Power BI Service (cloud) cannot reach a private DB: use an On-premises Data Gateway, or a managed Postgres
  (Option B) with SSL and an IP allow-list.
- To survive reboots add `restart: unless-stopped` to the services.

### Option B: managed services
| Component | Managed equivalent |
|---|---|
| Kafka | Confluent Cloud, AWS MSK, Azure Event Hubs (Kafka endpoint) |
| Spark + Delta | Databricks job (same script; set `DELTA_PATH`/`CHECKPOINT_PATH` to `s3://` or `abfss://` paths) |
| PostgreSQL | AWS RDS, Azure Database for PostgreSQL, Supabase |
| Power BI | Power BI Service with DirectQuery to the managed Postgres |

Set `KAFKA_BOOTSTRAP`, `KAFKA_SASL_JAAS`
(`org.apache.kafka.common.security.plain.PlainLoginModule required username="KEY" password="SECRET";`),
`PG_URL`/`PG_USER`/`PG_PASS`; run `sql/init.sql` once on the managed Postgres. On Databricks remove the `--packages`
line (Delta and Kafka connectors are built in) and add the Postgres JDBC library.
These managed setups are not tested in this repo.

## 11. Troubleshooting
- **`failed to connect to the docker API ... dockerDesktopLinuxEngine`**: Docker Desktop is not running. Start it and wait for "Engine running".
- **Changed `sql/init.sql` but the views did not change**: PostgreSQL only runs init scripts on first start. Re-apply with `docker compose exec -T postgres psql -U orders -d orders_db -f /sql/init.sql` (safe to repeat).
- **Revenue-drop table lists minutes before the run, or "Last minute vs baseline" shows thousands of %**: you are on the first version of the view. Re-apply `sql/init.sql` as above.
- **Grafana panels show "No data"**: no orders in the selected range. Run a producer, or widen the time range. If every panel shows a datasource error, check `docker compose logs grafana` and that `.env` has the same `POSTGRES_*` values Postgres was first started with.
- **Grafana login fails after changing `GRAFANA_ADMIN_PASSWORD`**: the password is only applied when the `grafana-data` volume is created. Run `docker compose down -v` (this also wipes the other volumes) or reset it with `docker compose exec grafana grafana cli admin reset-admin-password <new>`.
- **`reconcile.py` says connection refused**: wrong Postgres port. Check `docker compose ps` for the mapped port and set `POSTGRES_HOST_PORT` in `.env`.
- **Spark restarts in a loop**: `docker compose logs --tail 80 spark` and look for `Exception` / `Caused by`;
  check `docker inspect spark --format 'restarts={{.RestartCount}}'`.
- **Delta writes take several seconds per batch on Windows/macOS**: do not bind-mount Delta/checkpoint folders from the
  host; this repo uses the `spark-data` named volume, which was about 3x faster.
- **Reconcile shows many "unexpected ids"**: the database holds data from an earlier run. Reset (section 6) and run once.
- **Latency grows over the run**: you are above the sustainable rate. Lower `--rate`, raise `local[4]` in the compose command, or give Docker more CPU/RAM.
- **Resetting**: always delete the Delta table and the checkpoint together (see the note in `spark/streaming_job.py`): `docker compose down -v && rm -rf data`.
- **`data/ledger/ids.csv` not found**: the ledger is written only when the producer finishes, and a reset deletes it. Run the producer to completion, then reconcile.

## 12. Resume bullets (numbers measured on the setup above)
- Streamed ~1,000 order events/sec through Kafka and Spark Structured Streaming with 3.5–4.3 s steady-state p95
  end-to-end latency across two 2-minute runs (9–10 s p95 including warm-up), producer → PostgreSQL, on a
  single-node Docker setup (Intel i7-13620H, 16 GB RAM).
- Handled late and duplicate events with watermarking, in-stream dedup and idempotent sinks (Delta transactional
  appends, PostgreSQL `ON CONFLICT DO NOTHING`): 0 duplicate rows and 0 missing orders in two 120,000-order
  reconciliation runs (7,066 injected duplicates and 12,084 late events in total), and again after a mid-run Spark
  restart (1,737 injected duplicates).
- Built a provisioned Grafana dashboard (datasource and 21 panels as code) with live throughput, p50/p95/p99 latency,
  data-freshness and revenue-drop detection KPIs over the PostgreSQL sink.
