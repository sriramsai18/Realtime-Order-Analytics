CREATE TABLE IF NOT EXISTS orders (
    order_id      TEXT PRIMARY KEY,           -- idempotency key
    customer_id   TEXT,
    product_id    TEXT,
    category      TEXT,
    quantity      INT,
    amount        NUMERIC(12,2),
    currency      TEXT,
    status        TEXT,
    event_ts      TIMESTAMPTZ NOT NULL,       -- business time
    produced_ts   TIMESTAMPTZ,                -- time producer sent it
    kafka_ts      TIMESTAMPTZ,
    processed_ts  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()  -- time it landed in Postgres
);
CREATE INDEX IF NOT EXISTS idx_orders_event_ts ON orders (event_ts);
CREATE INDEX IF NOT EXISTS idx_orders_processed_ts ON orders (processed_ts);

-- Staging table Spark overwrites on each micro-batch
CREATE UNLOGGED TABLE IF NOT EXISTS stg_orders (
    order_id TEXT, customer_id TEXT, product_id TEXT, category TEXT,
    quantity INT, amount NUMERIC(12,2), currency TEXT, status TEXT,
    event_ts TIMESTAMPTZ, produced_ts TIMESTAMPTZ, kafka_ts TIMESTAMPTZ
);

-- Revenue by minute and category (late events automatically land in the correct minute)
CREATE OR REPLACE VIEW revenue_per_minute AS
SELECT date_trunc('minute', event_ts) AS minute,
       category,
       count(*)    AS orders,
       sum(amount) AS revenue
FROM orders
WHERE status <> 'CANCELLED'
GROUP BY 1, 2;

-- Revenue-drop detector: each minute vs the average of the previous 15 minutes (last 6h only).
-- An "active" minute has at least 100 orders. The baseline averages ACTIVE minutes only, so idle time
-- before a run and stray late events do not distort it. It is trusted only after 3 active minutes;
-- until then pct_vs_baseline is NULL ("no baseline yet") and is_drop is false.
-- (100 orders/min and 3 minutes are the two tunable constants below.)
CREATE OR REPLACE VIEW revenue_trend AS
WITH grid AS (
    SELECT generate_series(date_trunc('minute', now() - interval '6 hours'),
                           date_trunc('minute', now()), interval '1 minute') AS minute
), m AS (
    SELECT date_trunc('minute', event_ts) AS minute, count(*) AS orders, sum(amount) AS revenue
    FROM orders
    WHERE status <> 'CANCELLED' AND event_ts > now() - interval '6 hours'
    GROUP BY 1
), j AS (
    SELECT g.minute, coalesce(m.orders, 0) AS orders, coalesce(m.revenue, 0) AS revenue
    FROM grid g LEFT JOIN m USING (minute)
), w AS (
    SELECT minute, orders, revenue,
           avg(revenue) FILTER (WHERE orders >= 100) OVER w15  AS baseline_15m,
           count(*)     FILTER (WHERE orders >= 100) OVER w15  AS active_minutes
    FROM j
    WINDOW w15 AS (ORDER BY minute ROWS BETWEEN 15 PRECEDING AND 1 PRECEDING)
)
SELECT minute, orders, revenue, baseline_15m,
       CASE WHEN active_minutes >= 3 THEN revenue / NULLIF(baseline_15m, 0) - 1 END      AS pct_vs_baseline,
       coalesce(active_minutes >= 3 AND revenue < 0.7 * baseline_15m, false)             AS is_drop,
       active_minutes
FROM w;

-- End-to-end latency (producer send -> row visible in Postgres)
CREATE OR REPLACE VIEW latency_per_minute AS
SELECT date_trunc('minute', processed_ts) AS minute,
       count(*) AS orders,
       percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM processed_ts - produced_ts)) AS p50_sec,
       percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM processed_ts - produced_ts)) AS p95_sec,
       max(extract(epoch FROM processed_ts - produced_ts)) AS max_sec
FROM orders
GROUP BY 1;
