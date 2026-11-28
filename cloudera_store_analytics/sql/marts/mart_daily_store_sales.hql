-- =====================================================================================================
-- mart_daily_store_sales.hql
--
-- Builds synth_mart.daily_store_sales: one row per store x channel x sale day with sales, margin, returns,
-- loyalty / promo mix and the comparable same-day-last-year figure.
--
-- Runs as the first hive2 action of oozie wf_marts_reporting_daily (after build_fact_sales and
-- build_fact_returns). Read by v_store_sales_wow, reporting/daily_sales_report.py,
-- marts/mart_exec_kpi_dashboard.hql and marts/impala_daily_flash_sales.sql (after impala_refresh.sh).
--
-- Sources : synth_core.fact_sales_txn, synth_core.fact_returns, synth_core.dim_store, synth_core.dim_date
-- Target  : synth_mart.daily_store_sales, partition sale_dt (dynamic)
--
-- Reprocessing window: the 7 sale days ending run_dt are rebuilt on every run. FactSalesBuildJob rewrites
-- late-arriving partitions up to business.late_arrival_window_days (7) back, so the mart has to follow.
--
-- Amount conventions:
--   * amounts are in the store's currency (store_format / region tell you which), not USD. Chain roll-ups
--     in USD live in margin_summary and exec_kpi_dashboard.
--   * *_pct columns are percentages (31.25 = 31.25 %).
--   * returns are booked on the day and at the store/channel that processed them, not the original sale.
--   * ly_net_amt uses dim_date.same_day_ly_date (date - 364, same weekday) and is only filled for
--     comparable stores (dim_store.is_comparable). yoy_growth_pct is NULL when there is no LY.
--
-- Parameters (hivevar):
--   run_dt : business date of the run, YYYY-MM-DD (last sale day rebuilt)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar run_dt=2024-01-15 -f sql/marts/mart_daily_store_sales.hql
--
-- Change history:
--   2019-05-06  RDE-170   KM   initial version from fact_sales_line (txn counts with COUNT DISTINCT)
--   2019-12-02  RDE-455   RB   switched to fact_sales_txn, 4x faster, txn_count no longer distinct-based
--   2020-07-21  RDE-870   JT   returns netted, net_after_returns_amt
--   2021-03-30  RDE-1120  KM   LY via dim_date.same_day_ly_date, comparable stores only
--   2022-06-14  RDE-1655  AS   7-day reprocessing window to follow late-arrival partition rewrites
--   2023-11-07  RDE-2190  HW   promo_sales_pct and loyalty_txn_pct exclude return transactions
-- =====================================================================================================

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.etl;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=50;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=268435456;
SET hive.exec.parallel=true;
SET hive.vectorized.execution.enabled=true;
SET hive.optimize.ppd=true;
-- the open-store check below crosses 7 days with ~1,200 stores
SET hive.strict.checks.cartesian.product=false;
SET spark.executor.memory=8g;
SET spark.executor.cores=4;


WITH run_days AS (
    -- the 7 sale days being rebuilt and their comparable LY days
    SELECT
        date_format(d.calendar_date, 'yyyy-MM-dd')                   AS sale_dt,
        date_format(d.same_day_ly_date, 'yyyy-MM-dd')                AS ly_sale_dt,
        d.is_holiday,
        d.fiscal_period_id
    FROM synth_core.dim_date d
    WHERE d.calendar_date >= CAST(date_sub('${hivevar:run_dt}', 6) AS DATE)
      AND d.calendar_date <= CAST('${hivevar:run_dt}' AS DATE)
),

stores AS (
    SELECT
        s.store_id,
        s.store_name,
        s.region_cd,
        s.district_cd,
        s.store_format,
        s.is_comparable,
        s.open_date,
        s.close_date
    FROM synth_core.dim_store s
),

-- Only commercial transactions reach fact_sales_txn: register sign-on/sign-off, cashier password reset
-- prompts and drawer counts are dropped by the POS adapter upstream, so no event filter is needed here.
-- VOID and NO_SALE headers never produce lines and are not in the fact either.
txn_daily AS (
    SELECT
        t.sale_dt,
        t.store_id,
        t.channel,
        sum(CASE WHEN t.is_return_txn THEN 0 ELSE 1 END)             AS txn_count,
        sum(CAST(t.unit_count AS BIGINT))                            AS unit_count,
        sum(t.gross_amt)                                             AS gross_amt,
        sum(t.discount_amt)                                          AS discount_amt,
        sum(t.net_amt)                                               AS net_amt,
        sum(t.tax_amt)                                               AS tax_amt,
        sum(t.cost_amt)                                              AS cost_amt,
        sum(t.margin_amt)                                            AS margin_amt,
        sum(CASE WHEN NOT t.is_return_txn AND t.loyalty_id IS NOT NULL THEN 1 ELSE 0 END)
                                                                     AS loyalty_txn_count,
        sum(CASE WHEN NOT t.is_return_txn AND t.has_promo THEN t.net_amt ELSE 0 END)
                                                                     AS promo_net_amt,
        sum(CASE WHEN NOT t.is_return_txn THEN t.net_amt ELSE 0 END) AS sale_net_amt
    FROM synth_core.fact_sales_txn t
    WHERE t.sale_dt >= date_sub('${hivevar:run_dt}', 6)
      AND t.sale_dt <= '${hivevar:run_dt}'
    GROUP BY t.sale_dt, t.store_id, t.channel
),

returns_daily AS (
    SELECT
        r.return_dt                                                  AS sale_dt,
        r.store_id,
        r.channel,
        sum(r.refund_amt)                                            AS return_amt,
        count(*)                                                     AS return_line_count
    FROM synth_core.fact_returns r
    WHERE r.return_dt >= date_sub('${hivevar:run_dt}', 6)
      AND r.return_dt <= '${hivevar:run_dt}'
    GROUP BY r.return_dt, r.store_id, r.channel
),

ly_daily AS (
    -- partition pruning needs constants: LY window = the run window shifted by 364 days
    SELECT
        l.sale_dt                                                    AS ly_sale_dt,
        l.store_id,
        l.channel,
        sum(l.net_amt)                                               AS ly_net_amt
    FROM synth_core.fact_sales_txn l
    WHERE l.sale_dt >= date_sub('${hivevar:run_dt}', 370)
      AND l.sale_dt <= date_sub('${hivevar:run_dt}', 364)
    GROUP BY l.sale_dt, l.store_id, l.channel
),

combined AS (
    -- days with returns but no sales (store closed for a refit, online returns only) still get a row
    SELECT
        coalesce(td.sale_dt, rd.sale_dt)                             AS sale_dt,
        coalesce(td.store_id, rd.store_id)                           AS store_id,
        coalesce(td.channel, rd.channel)                             AS channel,
        coalesce(td.txn_count, 0)                                    AS txn_count,
        coalesce(td.unit_count, 0)                                   AS unit_count,
        coalesce(td.gross_amt, 0)                                    AS gross_amt,
        coalesce(td.discount_amt, 0)                                 AS discount_amt,
        coalesce(td.net_amt, 0)                                      AS net_amt,
        coalesce(td.tax_amt, 0)                                      AS tax_amt,
        coalesce(td.cost_amt, 0)                                     AS cost_amt,
        coalesce(td.margin_amt, 0)                                   AS margin_amt,
        coalesce(td.loyalty_txn_count, 0)                            AS loyalty_txn_count,
        coalesce(td.promo_net_amt, 0)                                AS promo_net_amt,
        coalesce(td.sale_net_amt, 0)                                 AS sale_net_amt,
        coalesce(rd.return_amt, 0)                                   AS return_amt
    FROM txn_daily td
    FULL OUTER JOIN returns_daily rd
      ON (td.sale_dt = rd.sale_dt AND td.store_id = rd.store_id AND td.channel = rd.channel)
),

enriched AS (
    SELECT
        c.*,
        st.store_name,
        st.region_cd,
        st.district_cd,
        st.store_format,
        coalesce(st.is_comparable, false)                            AS is_comparable,
        rd.ly_sale_dt,
        CASE WHEN coalesce(st.is_comparable, false) THEN ly.ly_net_amt END
                                                                     AS ly_net_amt
    FROM combined c
    JOIN run_days rd
      ON (c.sale_dt = rd.sale_dt)
    LEFT OUTER JOIN stores st
      ON (c.store_id = st.store_id)
    LEFT OUTER JOIN ly_daily ly
      ON (ly.ly_sale_dt = rd.ly_sale_dt AND ly.store_id = c.store_id AND ly.channel = c.channel)
)

INSERT OVERWRITE TABLE synth_mart.daily_store_sales PARTITION (sale_dt)
SELECT
    e.store_id,
    coalesce(e.store_name, 'UNKNOWN STORE')                          AS store_name,
    coalesce(e.region_cd, 'UNK')                                     AS region_cd,
    e.district_cd,
    e.store_format,
    e.channel,
    CAST(e.txn_count AS BIGINT)                                      AS txn_count,
    CAST(e.unit_count AS BIGINT)                                     AS unit_count,
    CAST(e.gross_amt AS DECIMAL(18,2))                               AS gross_amt,
    CAST(e.discount_amt AS DECIMAL(18,2))                            AS discount_amt,
    CAST(e.net_amt AS DECIMAL(18,2))                                 AS net_amt,
    CAST(e.tax_amt AS DECIMAL(18,2))                                 AS tax_amt,
    CAST(e.cost_amt AS DECIMAL(18,2))                                AS cost_amt,
    CAST(e.margin_amt AS DECIMAL(18,2))                              AS margin_amt,
    CAST(CASE WHEN e.net_amt = 0 THEN NULL ELSE e.margin_amt / e.net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS margin_pct,
    CAST(e.return_amt AS DECIMAL(18,2))                              AS return_amt,
    CAST(e.net_amt - e.return_amt AS DECIMAL(18,2))                  AS net_after_returns_amt,
    CAST(CASE WHEN e.txn_count = 0 THEN NULL ELSE e.sale_net_amt / e.txn_count END AS DECIMAL(18,2))
                                                                     AS avg_ticket,
    CAST(CASE WHEN e.txn_count = 0 THEN NULL ELSE e.loyalty_txn_count / e.txn_count * 100 END AS DECIMAL(9,4))
                                                                     AS loyalty_txn_pct,
    CAST(CASE WHEN e.sale_net_amt = 0 THEN NULL ELSE e.promo_net_amt / e.sale_net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS promo_sales_pct,
    CAST(e.ly_net_amt AS DECIMAL(18,2))                              AS ly_net_amt,
    CAST(CASE WHEN e.ly_net_amt IS NULL OR e.ly_net_amt = 0 THEN NULL
              ELSE (e.net_amt - e.ly_net_amt) / e.ly_net_amt * 100 END AS DECIMAL(9,4))
                                                                     AS yoy_growth_pct,
    current_timestamp()                                              AS load_ts,
    e.sale_dt
FROM enriched e
DISTRIBUTE BY e.sale_dt
SORT BY e.store_id, e.channel;


-- -----------------------------------------------------------------------------------------------------
-- Post-load checks printed by beeline. wf_marts_reporting_daily greps for CHECK_FAILED and sends the
-- kill e-mail: stores open on the day without any row, and day totals that moved more than 0.5 % against
-- the fact (a late partition rewrite that happened while this file was running).
-- -----------------------------------------------------------------------------------------------------
WITH mart_days AS (
    SELECT m.sale_dt, count(DISTINCT m.store_id) AS store_cnt, sum(m.net_amt) AS mart_net_amt
    FROM synth_mart.daily_store_sales m
    WHERE m.sale_dt >= date_sub('${hivevar:run_dt}', 6)
      AND m.sale_dt <= '${hivevar:run_dt}'
    GROUP BY m.sale_dt
),

fact_days AS (
    SELECT f.sale_dt, sum(f.net_amt) AS fact_net_amt
    FROM synth_core.fact_sales_txn f
    WHERE f.sale_dt >= date_sub('${hivevar:run_dt}', 6)
      AND f.sale_dt <= '${hivevar:run_dt}'
    GROUP BY f.sale_dt
),

open_stores AS (
    SELECT date_format(d.calendar_date, 'yyyy-MM-dd') AS sale_dt, count(*) AS open_store_cnt
    FROM synth_core.dim_date d
    CROSS JOIN synth_core.dim_store s
    WHERE d.calendar_date >= CAST(date_sub('${hivevar:run_dt}', 6) AS DATE)
      AND d.calendar_date <= CAST('${hivevar:run_dt}' AS DATE)
      AND s.open_date <= d.calendar_date
      AND (s.close_date IS NULL OR s.close_date > d.calendar_date)
      AND s.store_format <> 'ONLINE_DC'
    GROUP BY date_format(d.calendar_date, 'yyyy-MM-dd')
)

SELECT
    md.sale_dt,
    md.store_cnt,
    os.open_store_cnt,
    md.mart_net_amt,
    fd.fact_net_amt,
    CASE
        WHEN md.store_cnt < os.open_store_cnt * 0.98 THEN 'CHECK_FAILED: missing stores'
        WHEN abs(md.mart_net_amt - fd.fact_net_amt) > abs(fd.fact_net_amt) * 0.005 THEN 'CHECK_FAILED: total drift'
        ELSE 'OK'
    END                                                              AS check_status
FROM mart_days md
LEFT OUTER JOIN fact_days fd ON (md.sale_dt = fd.sale_dt)
LEFT OUTER JOIN open_stores os ON (md.sale_dt = os.sale_dt)
ORDER BY md.sale_dt;
