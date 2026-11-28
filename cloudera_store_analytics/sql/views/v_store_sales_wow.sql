-- =====================================================================================================================
-- sql/views/v_store_sales_wow.sql                                                         (Impala 3.2, impala-shell)
--
-- Weekly roll-up of daily_store_sales per store and channel with week over week comparison.
-- Created through impala-shell: the view text is Impala SQL (dayofweek, days_sub, to_date), do not query from Hive.
--
--   impala-shell -i impalad-lb.cdh.synthmart.example:21000 -k --ssl -f sql/views/v_store_sales_wow.sql
--
-- Weeks run Sunday to Saturday like the retail calendar. The week start is derived from sale_dt instead of joining
-- dim_date because Impala 3.2 has no DATE type support. to_date() returns a STRING (YYYY-MM-DD) in this release.
-- The current week is partial, days_in_week tells how many daily partitions are in (7 = complete week).
-- Ratios are recomputed from the weekly sums, never averaged from the daily ratios.
-- The previous week values are only filled when the LAG row really is the week before, so a store that was
-- closed for a week (refit, storm) does not compare against an older week.
--
-- Readers: reporting/daily_sales_report.py
--
-- Change history
--   2020-12-07  HVL  RDE-985   first version for the weekly section of the daily sales report
--   2021-06-14  HVL  RDE-1228  previous week only when contiguous, closed weeks compared against old weeks
--   2023-03-13  HVL  RDE-2110  ly_net_amt and yoy_growth_pct rolled up from the daily comparable sales
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_mart.v_store_sales_wow;

CREATE VIEW synth_mart.v_store_sales_wow (
    week_start_dt               COMMENT 'Sunday that starts the retail week (YYYY-MM-DD)',
    store_id                    COMMENT 'Store id',
    store_name                  COMMENT 'Store name',
    region_cd                   COMMENT 'Region code',
    district_cd                 COMMENT 'Sales district',
    store_format                COMMENT 'Store format',
    channel                     COMMENT 'Sales channel: STORE, WEB or APP',
    days_in_week                COMMENT 'Daily partitions present for the week, 7 for a complete week',
    txn_count                   COMMENT 'Sales transactions of the week',
    unit_count                  COMMENT 'Units sold in the week',
    gross_amt                   COMMENT 'Gross sales in USD',
    discount_amt                COMMENT 'Discounts in USD',
    net_amt                     COMMENT 'Net sales in USD',
    cost_amt                    COMMENT 'Cost of goods sold in USD',
    margin_amt                  COMMENT 'Gross margin in USD',
    margin_pct                  COMMENT 'margin_amt over net_amt in percent',
    return_amt                  COMMENT 'Refunds in USD',
    net_after_returns_amt       COMMENT 'net_amt minus return_amt',
    avg_ticket                  COMMENT 'net_amt divided by txn_count',
    ly_net_amt                  COMMENT 'Net sales of the comparable days last year',
    yoy_growth_pct              COMMENT 'Growth of net_amt against ly_net_amt in percent',
    prev_week_net_amt           COMMENT 'Net sales of the previous week, null when that week is missing',
    wow_change_amt              COMMENT 'net_amt minus prev_week_net_amt',
    wow_growth_pct              COMMENT 'Week over week growth of net_amt in percent',
    prev_week_txn_count         COMMENT 'Transactions of the previous week, null when that week is missing',
    wow_txn_growth_pct          COMMENT 'Week over week growth of txn_count in percent'
)
COMMENT 'Weekly store and channel sales with week over week and year over year growth (Impala view)'
AS
WITH daily AS (
    SELECT
        to_date(date_sub(CAST(d.sale_dt AS TIMESTAMP), dayofweek(CAST(d.sale_dt AS TIMESTAMP)) - 1)) AS week_start_dt,
        d.sale_dt,
        d.store_id,
        d.store_name,
        d.region_cd,
        d.district_cd,
        d.store_format,
        d.channel,
        d.txn_count,
        d.unit_count,
        d.gross_amt,
        d.discount_amt,
        d.net_amt,
        d.cost_amt,
        d.margin_amt,
        d.return_amt,
        d.net_after_returns_amt,
        d.ly_net_amt
    FROM synth_mart.daily_store_sales d
),
weekly AS (
    SELECT
        week_start_dt,
        store_id,
        MAX(store_name)                 AS store_name,
        MAX(region_cd)                  AS region_cd,
        MAX(district_cd)                AS district_cd,
        MAX(store_format)               AS store_format,
        channel,
        COUNT(DISTINCT sale_dt)         AS days_in_week,
        SUM(txn_count)                  AS txn_count,
        SUM(unit_count)                 AS unit_count,
        SUM(gross_amt)                  AS gross_amt,
        SUM(discount_amt)               AS discount_amt,
        SUM(net_amt)                    AS net_amt,
        SUM(cost_amt)                   AS cost_amt,
        SUM(margin_amt)                 AS margin_amt,
        SUM(return_amt)                 AS return_amt,
        SUM(net_after_returns_amt)      AS net_after_returns_amt,
        SUM(ly_net_amt)                 AS ly_net_amt
    FROM daily
    GROUP BY week_start_dt, store_id, channel
),
with_prev AS (
    SELECT
        w.*,
        LAG(w.week_start_dt, 1) OVER (PARTITION BY w.store_id, w.channel ORDER BY w.week_start_dt) AS lag_week_start_dt,
        LAG(w.net_amt, 1) OVER (PARTITION BY w.store_id, w.channel ORDER BY w.week_start_dt)       AS lag_net_amt,
        LAG(w.txn_count, 1) OVER (PARTITION BY w.store_id, w.channel ORDER BY w.week_start_dt)     AS lag_txn_count
    FROM weekly w
)
SELECT
    p.week_start_dt,
    p.store_id,
    p.store_name,
    p.region_cd,
    p.district_cd,
    p.store_format,
    p.channel,
    p.days_in_week,
    p.txn_count,
    p.unit_count,
    p.gross_amt,
    p.discount_amt,
    p.net_amt,
    p.cost_amt,
    p.margin_amt,
    round(p.margin_amt / nullif(p.net_amt, 0) * 100, 4),
    p.return_amt,
    p.net_after_returns_amt,
    round(p.net_amt / nullif(p.txn_count, 0), 2),
    p.ly_net_amt,
    round((p.net_amt - p.ly_net_amt) / nullif(p.ly_net_amt, 0) * 100, 4),
    CASE WHEN p.lag_week_start_dt = to_date(days_sub(CAST(p.week_start_dt AS TIMESTAMP), 7)) THEN p.lag_net_amt END,
    CASE WHEN p.lag_week_start_dt = to_date(days_sub(CAST(p.week_start_dt AS TIMESTAMP), 7))
         THEN p.net_amt - p.lag_net_amt END,
    CASE WHEN p.lag_week_start_dt = to_date(days_sub(CAST(p.week_start_dt AS TIMESTAMP), 7))
         THEN round((p.net_amt - p.lag_net_amt) / nullif(p.lag_net_amt, 0) * 100, 4) END,
    CASE WHEN p.lag_week_start_dt = to_date(days_sub(CAST(p.week_start_dt AS TIMESTAMP), 7)) THEN p.lag_txn_count END,
    CASE WHEN p.lag_week_start_dt = to_date(days_sub(CAST(p.week_start_dt AS TIMESTAMP), 7))
         THEN round((p.txn_count - p.lag_txn_count) / nullif(CAST(p.lag_txn_count AS DOUBLE), 0) * 100, 4) END
FROM with_prev p;
