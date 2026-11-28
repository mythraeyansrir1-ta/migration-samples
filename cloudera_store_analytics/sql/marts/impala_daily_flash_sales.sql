-- =====================================================================================================
-- impala_daily_flash_sales.sql                                                          (Impala 3.2)
--
-- Daily flash sales report query: yesterday vs same day last year, week to date and period to date, per
-- store with region subtotals and the chain total, plus exception flags for the store operations desk.
--
-- Run by reporting/daily_sales_report.py (DailySalesReportJob) when reports.daily_sales.engine = impala.
-- The job renders ${hivevar:...} with common.sql_runner.render_sql and submits the text through
-- impala_utils.run_impala_query (impala-shell -q, request pool root.synthmart.reporting). impala-shell's
-- own --var syntax is not used, so do not run this file with impala-shell -f directly.
-- Requires `REFRESH synth_mart.daily_store_sales` after the Hive load (scripts/impala_refresh.sh does it).
--
-- Sources : synth_mart.daily_store_sales, synth_core.dim_store, synth_core.dim_date
-- Output  : one row per store, one per region (row_type REGION) and one CHAIN row, ordered for the report.
--           Amounts in store currency for store rows, region R04 and CHAIN rows mix CAD and USD exactly as
--           the legacy flash report always did (Finance uses margin_summary for USD).
--
-- Parameters (hivevar):
--   run_dt : business date reported ("yesterday" from the store's point of view), YYYY-MM-DD
--
-- Change history:
--   2020-03-10  RDE-610   RB   initial Impala version replacing the Hive flash query (8 min -> 9 s)
--   2021-05-25  RDE-1195  RB   WTD / PTD columns, region subtotals
--   2022-09-27  RDE-1795  DL   exception flags (sales drop, zero transactions, margin outlier)
--   2023-11-14  RDE-2203  HW   rank within region, MT_DOP=4
-- =====================================================================================================

SET REQUEST_POOL='root.synthmart.reporting';
SET MEM_LIMIT=6gb;
SET MT_DOP=4;
SET RUNTIME_FILTER_MODE=GLOBAL;

WITH report_day AS (
    SELECT
        to_date(d.calendar_date)                                     AS run_dt,
        to_date(d.week_start_date)                                   AS week_start_dt,
        to_date(d.fiscal_period_start_date)                          AS period_start_dt,
        to_date(d.same_day_ly_date)                                  AS ly_dt,
        d.fiscal_period_id,
        d.fiscal_week,
        d.is_holiday,
        d.holiday_name
    FROM synth_core.dim_date d
    WHERE d.calendar_date = CAST('${hivevar:run_dt}' AS TIMESTAMP)
),

store_days AS (
    -- 35-day constant window keeps partition pruning static, the exact WTD/PTD cut is done below
    SELECT
        m.store_id,
        m.store_name,
        m.region_cd,
        m.store_format,
        m.sale_dt,
        SUM(m.net_amt)                                               AS net_amt,
        SUM(m.ly_net_amt)                                            AS ly_net_amt,
        SUM(m.txn_count)                                             AS txn_count,
        SUM(m.margin_amt)                                            AS margin_amt,
        SUM(m.return_amt)                                            AS return_amt
    FROM synth_mart.daily_store_sales m
    WHERE m.sale_dt >= to_date(days_sub(CAST('${hivevar:run_dt}' AS TIMESTAMP), 35))
      AND m.sale_dt <= '${hivevar:run_dt}'
    GROUP BY m.store_id, m.store_name, m.region_cd, m.store_format, m.sale_dt
),

store_flash AS (
    SELECT STRAIGHT_JOIN
        sd.store_id,
        sd.store_name,
        sd.region_cd,
        sd.store_format,
        s.region_name,
        s.is_comparable,
        SUM(CASE WHEN sd.sale_dt = rd.run_dt THEN sd.net_amt END)                        AS day_net_amt,
        SUM(CASE WHEN sd.sale_dt = rd.run_dt THEN sd.ly_net_amt END)                     AS day_ly_net_amt,
        SUM(CASE WHEN sd.sale_dt = rd.run_dt THEN sd.txn_count END)                      AS day_txn_count,
        SUM(CASE WHEN sd.sale_dt = rd.run_dt THEN sd.margin_amt END)                     AS day_margin_amt,
        SUM(CASE WHEN sd.sale_dt = rd.run_dt THEN sd.return_amt END)                     AS day_return_amt,
        SUM(CASE WHEN sd.sale_dt >= rd.week_start_dt THEN sd.net_amt END)                AS wtd_net_amt,
        SUM(CASE WHEN sd.sale_dt >= rd.week_start_dt THEN sd.ly_net_amt END)             AS wtd_ly_net_amt,
        SUM(CASE WHEN sd.sale_dt >= rd.period_start_dt THEN sd.net_amt END)              AS ptd_net_amt,
        SUM(CASE WHEN sd.sale_dt >= rd.period_start_dt THEN sd.ly_net_amt END)           AS ptd_ly_net_amt,
        -- trailing 4 same weekdays, used for the "sales drop" flag on non-comparable stores
        AVG(CASE WHEN sd.sale_dt <> rd.run_dt
                  AND datediff(CAST(rd.run_dt AS TIMESTAMP), CAST(sd.sale_dt AS TIMESTAMP)) % 7 = 0
                 THEN sd.net_amt END)                                                    AS same_weekday_avg_net_amt
    FROM store_days sd
    CROSS JOIN /* +BROADCAST */ report_day rd
    LEFT JOIN /* +BROADCAST */ synth_core.dim_store s
      ON s.store_id = sd.store_id
    GROUP BY sd.store_id, sd.store_name, sd.region_cd, sd.store_format, s.region_name, s.is_comparable
),

store_rows AS (
    SELECT
        'STORE'                                                      AS row_type,
        f.region_cd,
        f.region_name,
        f.store_id,
        f.store_name,
        f.store_format,
        ZEROIFNULL(f.day_net_amt)                                    AS day_net_amt,
        f.day_ly_net_amt,
        ZEROIFNULL(f.day_txn_count)                                  AS day_txn_count,
        f.day_margin_amt,
        f.day_return_amt,
        ZEROIFNULL(f.wtd_net_amt)                                    AS wtd_net_amt,
        f.wtd_ly_net_amt,
        ZEROIFNULL(f.ptd_net_amt)                                    AS ptd_net_amt,
        f.ptd_ly_net_amt,
        f.same_weekday_avg_net_amt,
        RANK() OVER (PARTITION BY f.region_cd ORDER BY ZEROIFNULL(f.day_net_amt) DESC) AS rank_in_region,
        CASE
            WHEN ZEROIFNULL(f.day_txn_count) = 0 AND f.store_format <> 'ONLINE_DC'          THEN 'NO_TRANSACTIONS'
            WHEN f.day_ly_net_amt > 0 AND f.day_net_amt < f.day_ly_net_amt * 0.8            THEN 'DOWN_20PCT_VS_LY'
            WHEN f.day_ly_net_amt IS NULL AND f.same_weekday_avg_net_amt > 0
                 AND f.day_net_amt < f.same_weekday_avg_net_amt * 0.7                       THEN 'DOWN_30PCT_VS_4WK'
            WHEN f.day_net_amt > 0 AND (f.day_margin_amt / f.day_net_amt < 0.10
                                        OR f.day_margin_amt / f.day_net_amt > 0.60)        THEN 'MARGIN_OUTLIER'
            WHEN f.day_net_amt > 0 AND f.day_return_amt / f.day_net_amt > 0.25              THEN 'HIGH_RETURNS'
            ELSE NULL
        END                                                          AS exception_flag
    FROM store_flash f
),

region_rows AS (
    SELECT
        'REGION'                                                     AS row_type,
        r.region_cd,
        MAX(r.region_name)                                           AS region_name,
        CAST(NULL AS STRING)                                         AS store_id,
        CONCAT('Region ', r.region_cd, ' total')                     AS store_name,
        CAST(NULL AS STRING)                                         AS store_format,
        SUM(r.day_net_amt)                                           AS day_net_amt,
        SUM(r.day_ly_net_amt)                                        AS day_ly_net_amt,
        SUM(r.day_txn_count)                                         AS day_txn_count,
        SUM(r.day_margin_amt)                                        AS day_margin_amt,
        SUM(r.day_return_amt)                                        AS day_return_amt,
        SUM(r.wtd_net_amt)                                           AS wtd_net_amt,
        SUM(r.wtd_ly_net_amt)                                        AS wtd_ly_net_amt,
        SUM(r.ptd_net_amt)                                           AS ptd_net_amt,
        SUM(r.ptd_ly_net_amt)                                        AS ptd_ly_net_amt,
        CAST(NULL AS DOUBLE)                                         AS same_weekday_avg_net_amt,
        CAST(NULL AS BIGINT)                                         AS rank_in_region,
        CASE WHEN SUM(CASE WHEN r.exception_flag IS NOT NULL THEN 1 ELSE 0 END) > 0
             THEN CONCAT(CAST(SUM(CASE WHEN r.exception_flag IS NOT NULL THEN 1 ELSE 0 END) AS STRING),
                         ' store exception(s): ',
                         GROUP_CONCAT(DISTINCT r.exception_flag, ','))
        END                                                          AS exception_flag
    FROM store_rows r
    GROUP BY r.region_cd
),

chain_row AS (
    SELECT
        'CHAIN'                                                      AS row_type,
        'ALL'                                                        AS region_cd,
        'SynthMart chain'                                            AS region_name,
        CAST(NULL AS STRING)                                         AS store_id,
        'Chain total'                                                AS store_name,
        CAST(NULL AS STRING)                                         AS store_format,
        SUM(g.day_net_amt)                                           AS day_net_amt,
        SUM(g.day_ly_net_amt)                                        AS day_ly_net_amt,
        SUM(g.day_txn_count)                                         AS day_txn_count,
        SUM(g.day_margin_amt)                                        AS day_margin_amt,
        SUM(g.day_return_amt)                                        AS day_return_amt,
        SUM(g.wtd_net_amt)                                           AS wtd_net_amt,
        SUM(g.wtd_ly_net_amt)                                        AS wtd_ly_net_amt,
        SUM(g.ptd_net_amt)                                           AS ptd_net_amt,
        SUM(g.ptd_ly_net_amt)                                        AS ptd_ly_net_amt,
        CAST(NULL AS DOUBLE)                                         AS same_weekday_avg_net_amt,
        CAST(NULL AS BIGINT)                                         AS rank_in_region,
        CAST(NULL AS STRING)                                         AS exception_flag
    FROM region_rows g
),

all_rows AS (
    SELECT * FROM store_rows
    UNION ALL SELECT * FROM region_rows
    UNION ALL SELECT * FROM chain_row
)

SELECT
    a.row_type,
    a.region_cd,
    a.region_name,
    a.store_id,
    a.store_name,
    a.store_format,
    ROUND(a.day_net_amt, 2)                                          AS day_net_amt,
    ROUND(a.day_ly_net_amt, 2)                                       AS day_ly_net_amt,
    ROUND((a.day_net_amt - a.day_ly_net_amt) / NULLIFZERO(a.day_ly_net_amt) * 100, 2) AS day_yoy_pct,
    a.day_txn_count,
    ROUND(a.day_net_amt / NULLIFZERO(a.day_txn_count), 2)            AS day_avg_ticket,
    ROUND(a.day_margin_amt / NULLIFZERO(a.day_net_amt) * 100, 2)     AS day_margin_pct,
    ROUND(a.wtd_net_amt, 2)                                          AS wtd_net_amt,
    ROUND((a.wtd_net_amt - a.wtd_ly_net_amt) / NULLIFZERO(a.wtd_ly_net_amt) * 100, 2) AS wtd_yoy_pct,
    ROUND(a.ptd_net_amt, 2)                                          AS ptd_net_amt,
    ROUND((a.ptd_net_amt - a.ptd_ly_net_amt) / NULLIFZERO(a.ptd_ly_net_amt) * 100, 2) AS ptd_yoy_pct,
    a.rank_in_region,
    NVL(a.exception_flag, '')                                        AS exception_flag
FROM all_rows a
ORDER BY
    CASE a.row_type WHEN 'CHAIN' THEN 0 ELSE 1 END,
    a.region_cd,
    CASE a.row_type WHEN 'REGION' THEN 0 ELSE 1 END,
    a.rank_in_region
LIMIT 5000;
