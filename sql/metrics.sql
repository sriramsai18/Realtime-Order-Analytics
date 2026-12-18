-- Latency = producer send time -> row committed in PostgreSQL.
-- Run after a producer run. No time window, so it also works long after the run.
-- Two rows: the whole run (includes JVM / first-Delta-write warm-up; the conservative number)
-- and the steady state (rows produced more than 60 s after the first row).
WITH lat AS (
    SELECT produced_ts, extract(epoch FROM processed_ts - produced_ts) AS sec FROM orders
), t0 AS (SELECT min(produced_ts) AS t FROM lat)
SELECT 'whole_run' AS scope, count(*) AS orders,
       round((percentile_cont(0.50) WITHIN GROUP (ORDER BY sec))::numeric, 2) AS p50_sec,
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY sec))::numeric, 2) AS p95_sec,
       round((percentile_cont(0.99) WITHIN GROUP (ORDER BY sec))::numeric, 2) AS p99_sec
FROM lat
UNION ALL
SELECT 'steady_state_after_60s', count(*),
       round((percentile_cont(0.50) WITHIN GROUP (ORDER BY sec))::numeric, 2),
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY sec))::numeric, 2),
       round((percentile_cont(0.99) WITHIN GROUP (ORDER BY sec))::numeric, 2)
FROM lat, t0 WHERE lat.produced_ts > t0.t + interval '60 seconds';

-- Sink throughput: rows landed per second between first and last commit
SELECT count(*) AS total_orders,
       round(count(*) / NULLIF(extract(epoch FROM max(processed_ts) - min(processed_ts)), 0)) AS sink_orders_per_sec
FROM orders;

-- Latency per minute: p95 should be flat after the first (warm-up) minute if the rate is sustainable
SELECT minute, orders, round(p50_sec::numeric, 1) AS p50, round(p95_sec::numeric, 1) AS p95
FROM latency_per_minute ORDER BY minute;
