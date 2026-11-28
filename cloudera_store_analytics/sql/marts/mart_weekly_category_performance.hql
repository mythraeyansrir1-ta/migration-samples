-- =====================================================================================================
-- mart_weekly_category_performance.hql
--
-- Builds synth_mart.weekly_category_performance for one fiscal week (Sunday - Saturday): category x region x
-- channel sales, margin, promo share, returns, stock-outs, rank and share inside the department, and
-- week-over-week / year-over-year growth.
--
-- Runs from oozie wf_marts_reporting_daily behind the week-end decision (run date is a Saturday). Read by
-- analytics/category_performance.py, reporting/weekly_category_report.py and mart_exec_kpi_dashboard.hql.
--
-- Sources : synth_core.v_sales_enriched (sales lines with product/store/calendar attributes)
--           synth_core.fact_returns + synth_core.dim_product + synth_core.dim_store (returns by category)
--           synth_core.fact_inventory_daily (stock-out rate)
-- Target  : synth_mart.weekly_category_performance, partition week_start_dt (static)
--
-- Conventions:
--   * all amounts in USD: net from net_amt_usd, margin converted with the line's fx_rate_to_usd,
--     refunds from refund_amt_usd. Region R04 mixes CAD and USD stores, local amounts do not add up.
--   * returns are attributed to the category of the returned product version (fact_returns.product_sk).
--   * stockout_rate is a location metric: share of store x sku x day positions with is_stockout in the week.
--     It does not depend on the channel, the same value is repeated on every channel row of a region.
--     WEB/APP rows of region ONL get the S0900 fulfilment centre positions.
--   * the department share and rank are computed inside region x channel.
--   * wow uses the previous fiscal week, yoy the week starting 364 days earlier.
--
-- Parameters (hivevar):
--   week_start_dt : Sunday the fiscal week starts on, YYYY-MM-DD
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar week_start_dt=2024-01-07 \
--           -f sql/marts/mart_weekly_category_performance.hql
--
-- Change history:
--   2019-06-24  RDE-198   RB   initial version
--   2020-04-14  RDE-702   RB   USD conversion for the Canadian stores
--   2021-01-12  RDE-1050  KM   stockout_rate from fact_inventory_daily, rank and share in department
--   2022-03-22  RDE-1571  DL   wow via LAG over a two-week series instead of a second scan
--   2023-08-29  RDE-2051  HW   returns by product version (product_sk) instead of current category
-- =====================================================================================================

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.etl;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=536870912;
SET hive.exec.parallel=true;
SET hive.vectorized.execution.enabled=true;
SET hive.groupby.skewindata=false;
SET spark.executor.memory=12g;
SET spark.executor.cores=4;
SET spark.executor.instances=24;


WITH week_buckets AS (
    -- current week, previous week (wow) and the LY week (yoy), keyed by sale day
    SELECT
        date_format(d.calendar_date, 'yyyy-MM-dd')                   AS sale_dt,
        CASE
            WHEN d.calendar_date >= CAST('${hivevar:week_start_dt}' AS DATE)              THEN 'CUR'
            WHEN d.calendar_date >= CAST(date_sub('${hivevar:week_start_dt}', 7) AS DATE) THEN 'PRV'
            ELSE 'LY'
        END                                                          AS bucket,
        CASE
            WHEN d.calendar_date >= CAST(date_sub('${hivevar:week_start_dt}', 7) AS DATE)
                THEN date_format(d.week_start_date, 'yyyy-MM-dd')
            ELSE date_format(date_add(d.week_start_date, 364), 'yyyy-MM-dd')
        END                                                          AS week_key
    FROM synth_core.dim_date d
    WHERE (d.calendar_date >= CAST(date_sub('${hivevar:week_start_dt}', 7) AS DATE)
           AND d.calendar_date <= CAST(date_add('${hivevar:week_start_dt}', 6) AS DATE))
       OR (d.calendar_date >= CAST(date_sub('${hivevar:week_start_dt}', 364) AS DATE)
           AND d.calendar_date <= CAST(date_sub('${hivevar:week_start_dt}', 358) AS DATE))
),

sales AS (
    SELECT /*+ MAPJOIN(wb) */
        wb.bucket,
        wb.week_key,
        v.dept_cd,
        v.dept_name,
        v.category_cd,
        v.category_name,
        v.region_cd,
        v.channel,
        sum(v.net_amt_usd)                                           AS net_amt,
        sum(CASE WHEN v.is_return THEN 0 ELSE CAST(v.qty AS BIGINT) END) AS units,
        sum(v.margin_amt * v.fx_rate_to_usd)                         AS margin_amt,
        sum(CASE WHEN v.promo_id IS NOT NULL THEN v.net_amt_usd ELSE 0 END) AS promo_net_amt
    FROM synth_core.v_sales_enriched v
    JOIN week_buckets wb
      ON (v.sale_dt = wb.sale_dt)
    -- constant bounds so the view's fact partitions are pruned (two 7/14-day ranges out of ~1,800)
    WHERE ((v.sale_dt >= date_sub('${hivevar:week_start_dt}', 7) AND v.sale_dt <= date_add('${hivevar:week_start_dt}', 6))
        OR (v.sale_dt >= date_sub('${hivevar:week_start_dt}', 364) AND v.sale_dt <= date_sub('${hivevar:week_start_dt}', 358)))
    GROUP BY wb.bucket, wb.week_key, v.dept_cd, v.dept_name, v.category_cd, v.category_name, v.region_cd, v.channel
),

weekly_series AS (
    -- PRV and CUR rows of the same key in one series, LAG gives last week's value
    SELECT
        s.*,
        LAG(s.net_amt) OVER (
            PARTITION BY s.category_cd, s.region_cd, s.channel
            ORDER BY s.week_key
        )                                                            AS prev_week_net_amt,
        LAG(s.week_key) OVER (
            PARTITION BY s.category_cd, s.region_cd, s.channel
            ORDER BY s.week_key
        )                                                            AS prev_week_key
    FROM sales s
    WHERE s.bucket IN ('PRV', 'CUR')
),

current_week AS (
    SELECT
        w.dept_cd, w.dept_name, w.category_cd, w.category_name, w.region_cd, w.channel,
        w.net_amt, w.units, w.margin_amt, w.promo_net_amt,
        -- a category that did not sell last week has no PRV row, LAG would pick nothing or an older key
        CASE WHEN w.prev_week_key = date_format(date_sub('${hivevar:week_start_dt}', 7), 'yyyy-MM-dd')
             THEN w.prev_week_net_amt END                            AS prev_week_net_amt
    FROM weekly_series w
    WHERE w.bucket = 'CUR'
),

ly_week AS (
    SELECT s.category_cd, s.region_cd, s.channel, s.net_amt AS ly_net_amt
    FROM sales s
    WHERE s.bucket = 'LY'
),

returns_week AS (
    SELECT /*+ MAPJOIN(p, st) */
        p.category_cd,
        st.region_cd,
        r.channel,
        sum(r.refund_amt_usd)                                        AS return_amt
    FROM synth_core.fact_returns r
    JOIN synth_core.dim_product p
      ON (r.product_sk = p.product_sk)
    JOIN synth_core.dim_store st
      ON (r.store_sk = st.store_sk)
    WHERE r.return_dt >= '${hivevar:week_start_dt}'
      AND r.return_dt <= date_add('${hivevar:week_start_dt}', 6)
    GROUP BY p.category_cd, st.region_cd, r.channel
),

stockouts_week AS (
    SELECT /*+ MAPJOIN(p, st) */
        p.category_cd,
        st.region_cd,
        count(*)                                                     AS position_days,
        sum(CASE WHEN i.is_stockout THEN 1 ELSE 0 END)               AS stockout_days
    FROM synth_core.fact_inventory_daily i
    JOIN synth_core.dim_product p
      ON (i.product_sk = p.product_sk)
    JOIN synth_core.dim_store st
      ON (i.store_sk = st.store_sk)
    WHERE i.snapshot_dt >= '${hivevar:week_start_dt}'
      AND i.snapshot_dt <= date_add('${hivevar:week_start_dt}', 6)
      -- only ranged positions: an item never ranged in a store is not a stock-out
      AND (i.on_hand_qty <> 0 OR i.on_order_qty > 0 OR i.in_transit_qty > 0 OR i.safety_stock_qty > 0)
    GROUP BY p.category_cd, st.region_cd
),

assembled AS (
    SELECT
        c.dept_cd,
        c.dept_name,
        c.category_cd,
        c.category_name,
        c.region_cd,
        c.channel,
        c.net_amt,
        c.units,
        c.margin_amt,
        c.promo_net_amt,
        coalesce(rw.return_amt, 0)                                   AS return_amt,
        CASE WHEN sw.position_days > 0 THEN sw.stockout_days / sw.position_days * 100 END
                                                                     AS stockout_rate,
        c.prev_week_net_amt,
        ly.ly_net_amt
    FROM current_week c
    LEFT OUTER JOIN returns_week rw
      ON (rw.category_cd = c.category_cd AND rw.region_cd = c.region_cd AND rw.channel = c.channel)
    LEFT OUTER JOIN stockouts_week sw
      ON (sw.category_cd = c.category_cd AND sw.region_cd = c.region_cd)
    LEFT OUTER JOIN ly_week ly
      ON (ly.category_cd = c.category_cd AND ly.region_cd = c.region_cd AND ly.channel = c.channel)
),

ranked AS (
    SELECT
        a.*,
        RANK() OVER (PARTITION BY a.dept_cd, a.region_cd, a.channel ORDER BY a.net_amt DESC)
                                                                     AS net_amt_rank_in_dept,
        sum(a.net_amt) OVER (PARTITION BY a.dept_cd, a.region_cd, a.channel)
                                                                     AS dept_net_amt
    FROM assembled a
)

INSERT OVERWRITE TABLE synth_mart.weekly_category_performance PARTITION (week_start_dt = '${hivevar:week_start_dt}')
SELECT
    k.dept_cd,
    k.dept_name,
    k.category_cd,
    k.category_name,
    k.region_cd,
    k.channel,
    CAST(k.net_amt AS DECIMAL(18,2))                                 AS net_amt,
    CAST(k.units AS BIGINT)                                          AS units,
    CAST(k.margin_amt AS DECIMAL(18,2))                              AS margin_amt,
    CAST(CASE WHEN k.net_amt = 0 THEN NULL ELSE k.margin_amt / k.net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS margin_pct,
    CAST(k.promo_net_amt AS DECIMAL(18,2))                           AS promo_net_amt,
    CAST(CASE WHEN k.net_amt = 0 THEN NULL ELSE k.promo_net_amt / k.net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS promo_share_pct,
    CAST(k.return_amt AS DECIMAL(18,2))                              AS return_amt,
    CAST(CASE WHEN k.net_amt = 0 THEN NULL ELSE k.return_amt / k.net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS return_rate,
    CAST(k.stockout_rate AS DECIMAL(9,4))                            AS stockout_rate,
    CAST(k.net_amt_rank_in_dept AS INT)                              AS net_amt_rank_in_dept,
    CAST(CASE WHEN k.dept_net_amt = 0 THEN NULL ELSE k.net_amt / k.dept_net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS share_of_dept_pct,
    CAST(CASE WHEN k.prev_week_net_amt IS NULL OR k.prev_week_net_amt = 0 THEN NULL
              ELSE (k.net_amt - k.prev_week_net_amt) / k.prev_week_net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS wow_growth_pct,
    CAST(CASE WHEN k.ly_net_amt IS NULL OR k.ly_net_amt = 0 THEN NULL
              ELSE (k.net_amt - k.ly_net_amt) / k.ly_net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS yoy_growth_pct,
    current_timestamp()                                              AS load_ts
FROM ranked k;


-- -----------------------------------------------------------------------------------------------------
-- Top movers for the weekly report e-mail body (printed by beeline, copied by run_reports.sh):
-- categories whose chain-level yoy growth is in the top or bottom decile of the week.
-- -----------------------------------------------------------------------------------------------------
WITH chain_category AS (
    SELECT
        w.dept_name,
        w.category_cd,
        w.category_name,
        sum(w.net_amt)                                               AS net_amt,
        sum(CASE WHEN w.yoy_growth_pct IS NOT NULL
                 THEN w.net_amt / (1 + w.yoy_growth_pct / 100) END)  AS ly_net_amt_est
    FROM synth_mart.weekly_category_performance w
    WHERE w.week_start_dt = '${hivevar:week_start_dt}'
    GROUP BY w.dept_name, w.category_cd, w.category_name
),

scored AS (
    SELECT
        cc.*,
        CASE WHEN cc.ly_net_amt_est > 0 THEN (cc.net_amt - cc.ly_net_amt_est) / cc.ly_net_amt_est * 100 END
                                                                     AS chain_yoy_pct
    FROM chain_category cc
),

deciles AS (
    SELECT
        sc.*,
        NTILE(10) OVER (ORDER BY sc.chain_yoy_pct)                   AS yoy_decile,
        PERCENT_RANK() OVER (ORDER BY sc.net_amt)                    AS size_pct_rank
    FROM scored sc
    WHERE sc.chain_yoy_pct IS NOT NULL
)

SELECT
    CASE WHEN dc.yoy_decile = 10 THEN 'TOP' ELSE 'BOTTOM' END        AS mover_type,
    dc.dept_name,
    dc.category_cd,
    dc.category_name,
    round(dc.net_amt, 2)                                             AS net_amt_usd,
    round(dc.chain_yoy_pct, 2)                                       AS yoy_growth_pct,
    round(dc.size_pct_rank, 3)                                       AS size_percentile
FROM deciles dc
WHERE dc.yoy_decile IN (1, 10)
  -- the long tail swings wildly on tiny bases, keep categories above the 20th size percentile
  AND dc.size_pct_rank >= 0.2
ORDER BY mover_type DESC, yoy_growth_pct DESC;
