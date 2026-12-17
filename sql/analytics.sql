-- Example analytics on the gold and ops tables.
-- Run with:  python -m telecom_lakehouse.pipeline sql sql/analytics.sql
-- (every table is registered as a view: gold/region_daily_kpis -> gold_region_daily_kpis)
-- On Databricks, replace the view names with your catalog tables or delta.`<path>`.

-- 1. Daily network totals
SELECT event_date,
       SUM(active_subscribers)                         AS active_subscribers,
       ROUND(SUM(revenue_xaf))                         AS revenue_xaf,
       ROUND(SUM(revenue_xaf) / SUM(active_subscribers), 2) AS arpu_xaf,
       ROUND(SUM(voice_minutes))                       AS voice_minutes,
       ROUND(SUM(data_mb) / 1024, 1)                   AS data_gb
FROM gold_region_daily_kpis
GROUP BY event_date
ORDER BY event_date;

-- 2. Revenue and ARPU by segment and tariff plan (latest day)
SELECT segment, tariff_plan,
       COUNT(*)                          AS subscribers,
       ROUND(SUM(revenue_xaf))           AS revenue_xaf,
       ROUND(AVG(revenue_xaf), 2)        AS arpu_xaf,
       ROUND(AVG(data_mb), 1)            AS avg_data_mb
FROM gold_subscriber_daily_usage
WHERE event_date = (SELECT MAX(event_date) FROM gold_subscriber_daily_usage)
GROUP BY segment, tariff_plan
ORDER BY revenue_xaf DESC;

-- 3. Busiest cells (latest day)
SELECT cell_id, region, technology, unique_subscribers,
       ROUND(voice_minutes) AS voice_minutes, ROUND(data_mb / 1024, 2) AS data_gb,
       ROUND(revenue_xaf) AS revenue_xaf
FROM gold_cell_daily_traffic
WHERE event_date = (SELECT MAX(event_date) FROM gold_cell_daily_traffic)
ORDER BY data_gb DESC
LIMIT 10;

-- 4. Share of revenue from data, by region
SELECT home_region AS region,
       ROUND(SUM(data_revenue_xaf) / SUM(revenue_xaf) * 100, 1) AS data_revenue_pct,
       ROUND(SUM(voice_revenue_xaf) / SUM(revenue_xaf) * 100, 1) AS voice_revenue_pct
FROM gold_subscriber_daily_usage
GROUP BY home_region
ORDER BY data_revenue_pct DESC;

-- 5. Data quality pass rate per table and day
SELECT batch_date, table_name,
       MAX(rows_checked)                    AS rows_checked,
       SUM(IF(severity = 'error', rows_failed, 0)) AS error_failures,
       SUM(IF(severity = 'warn', rows_failed, 0))  AS warnings,
       ROUND(MIN(pass_rate) * 100, 2)       AS worst_rule_pass_pct
FROM ops_dq_results
GROUP BY batch_date, table_name
ORDER BY batch_date, table_name;

-- 6. Step durations
SELECT batch_date, step, status, seconds
FROM ops_pipeline_runs
ORDER BY started_at;
