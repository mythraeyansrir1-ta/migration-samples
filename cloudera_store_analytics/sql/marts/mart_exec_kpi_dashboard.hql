-- =====================================================================================================
-- mart_exec_kpi_dashboard.hql
--
-- Base KPI rows for the executive dashboard. A single SELECT (no INSERT): analytics/exec_kpi_builder.py
-- (ExecKpiBuildJob) runs it with SqlRunner.query_file(), unions the rows of
-- marts/mart_demand_forecast_accuracy.hql, adds kpi_target from business.kpi_targets, variance, yoy change,
-- RAG status and load_ts, and writes synth_mart.exec_kpi_dashboard (partition report_dt).
-- Because Spark executes it, keep it to syntax both Spark SQL 2.4 and Hive 2.1 accept (beeline is used
-- to debug it): no scalar subqueries, no NULLIF, no Hive-only functions.
--
-- Output contract (one row per KPI x region x channel, same shape as mart_demand_forecast_accuracy.hql):
--   kpi_group     STRING   SALES | MARGIN | CATEGORY | INVENTORY | CUSTOMER | PROMO | STORE
--   kpi_name      STRING   names that have a target use the business.kpi_targets key
--                          (net_sales_growth_pct, gross_margin_pct, stockout_rate_pct, loyalty_penetration_pct,
--                           churn_high_risk_pct, promo_roi, return_rate_pct)
--   region_cd     STRING   R01..R04, ONL, or ALL
--   channel       STRING   STORE, WEB, APP, or ALL
--   kpi_value     DOUBLE   percentages as 0-100 values, amounts in the source mart's currency basis
--   kpi_value_ly  DOUBLE   same KPI last year where the source carries it, else NULL
--   kpi_detail    MAP<STRING,STRING>  source_table, window, as_of_dt, basis (+ numerator / denominator)
--
-- Windows (report_dt = business date just closed):
--   SALES      fiscal period to date, from synth_mart.daily_store_sales (LY = comparable stores only)
--   MARGIN     last closed fiscal period, synth_mart.margin_summary
--   CATEGORY   latest fiscal week on or before report_dt, synth_mart.weekly_category_performance
--   INVENTORY  latest snapshot within 3 days, synth_mart.inventory_health
--   CUSTOMER   latest snapshot within 3 days, synth_mart.customer_360
--   PROMO      promotions ending this month or last month, synth_mart.promo_effectiveness
--   STORE      last closed fiscal period, synth_features.store_performance_features
-- Every source is pruned with a constant date window first, then narrowed to the exact window by joins.
--
-- Parameters (hivevar):
--   report_dt : business date the dashboard is built for, YYYY-MM-DD
--
-- Usage (debugging only, the job passes report_dt itself):
--   beeline -u "$HIVE_JDBC_URL" --hivevar report_dt=2024-01-15 -f sql/marts/mart_exec_kpi_dashboard.hql
--
-- Change history:
--   2020-02-17  RDE-571   DL   initial version (sales and margin only), INSERT into exec_kpi_dashboard
--   2020-09-29  RDE-951   DL   inventory, customer and promo groups
--   2021-06-01  RDE-1210  KM   turned into a pure SELECT consumed by ExecKpiBuildJob (targets moved to config)
--   2022-05-10  RDE-1612  AS   region / channel roll-ups with explicit ALL rows, kpi_detail map
--   2023-02-21  RDE-1874  HW   STORE group from store_performance_features, comparable-only growth
-- =====================================================================================================

WITH report_day AS (
    SELECT
        d.calendar_date,
        d.week_start_date,
        d.fiscal_period_id,
        d.fiscal_period_start_date,
        d.fiscal_period_end_date
    FROM synth_core.dim_date d
    WHERE d.calendar_date = CAST('${hivevar:report_dt}' AS DATE)
),

closed_period AS (
    -- the fiscal period that ended the day before the current one started
    SELECT
        p.fiscal_period_id,
        p.fiscal_period_start_date,
        p.fiscal_period_end_date
    FROM synth_core.dim_date p
    JOIN report_day r
      ON (p.calendar_date = date_sub(r.fiscal_period_start_date, 1))
),

ptd_days AS (
    SELECT date_format(d.calendar_date, 'yyyy-MM-dd') AS sale_dt
    FROM synth_core.dim_date d
    CROSS JOIN report_day r
    WHERE d.calendar_date >= r.fiscal_period_start_date
      AND d.calendar_date <= r.calendar_date
),

-- ===================================================================================== SALES
sales_base AS (
    SELECT
        m.region_cd,
        m.channel,
        sum(m.net_amt)                                               AS net_amt,
        sum(CASE WHEN m.ly_net_amt IS NOT NULL THEN m.net_amt ELSE 0 END) AS comp_net_amt,
        sum(m.ly_net_amt)                                            AS comp_ly_net_amt,
        sum(m.margin_amt)                                            AS margin_amt,
        sum(m.return_amt)                                            AS return_amt,
        sum(m.txn_count)                                             AS txn_count,
        sum(m.loyalty_txn_pct * m.txn_count / 100)                   AS loyalty_txn_count,
        sum(m.promo_sales_pct * m.net_amt / 100)                     AS promo_net_amt
    FROM synth_mart.daily_store_sales m
    JOIN ptd_days pd
      ON (m.sale_dt = pd.sale_dt)
    WHERE m.sale_dt >= date_sub('${hivevar:report_dt}', 35)
      AND m.sale_dt <= '${hivevar:report_dt}'
    GROUP BY m.region_cd, m.channel
),

sales_levels AS (
    SELECT b.region_cd, b.channel, b.net_amt, b.comp_net_amt, b.comp_ly_net_amt, b.margin_amt,
           b.return_amt, b.txn_count, b.loyalty_txn_count, b.promo_net_amt
    FROM sales_base b
    UNION ALL
    SELECT b.region_cd, 'ALL', sum(b.net_amt), sum(b.comp_net_amt), sum(b.comp_ly_net_amt), sum(b.margin_amt),
           sum(b.return_amt), sum(b.txn_count), sum(b.loyalty_txn_count), sum(b.promo_net_amt)
    FROM sales_base b
    GROUP BY b.region_cd
    UNION ALL
    SELECT 'ALL', 'ALL', sum(b.net_amt), sum(b.comp_net_amt), sum(b.comp_ly_net_amt), sum(b.margin_amt),
           sum(b.return_amt), sum(b.txn_count), sum(b.loyalty_txn_count), sum(b.promo_net_amt)
    FROM sales_base b
),

sales_kpis AS (
    SELECT
        'SALES'                                                      AS kpi_group,
        k.kpi_name,
        s.region_cd,
        s.channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.daily_store_sales',
            'window', 'PTD',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis)                                        AS kpi_detail
    FROM sales_levels s
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'net_sales_amt',
                     'kpi_value', CAST(s.net_amt AS DOUBLE),
                     'kpi_value_ly', CAST(s.comp_ly_net_amt AS DOUBLE),
                     'basis', 'sum(net_amt), LY comparable stores only'),
        named_struct('kpi_name', 'net_sales_growth_pct',
                     'kpi_value', CAST(CASE WHEN s.comp_ly_net_amt > 0
                                            THEN (s.comp_net_amt - s.comp_ly_net_amt) / s.comp_ly_net_amt * 100
                                       END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'comparable store net vs same day last year'),
        named_struct('kpi_name', 'gross_margin_pct',
                     'kpi_value', CAST(CASE WHEN s.net_amt <> 0 THEN s.margin_amt / s.net_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'sum(margin_amt) / sum(net_amt)'),
        named_struct('kpi_name', 'loyalty_penetration_pct',
                     'kpi_value', CAST(CASE WHEN s.txn_count > 0 THEN s.loyalty_txn_count / s.txn_count * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'loyalty transactions / transactions'),
        named_struct('kpi_name', 'return_rate_pct',
                     'kpi_value', CAST(CASE WHEN s.net_amt <> 0 THEN s.return_amt / s.net_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'sum(return_amt) / sum(net_amt)'),
        named_struct('kpi_name', 'promo_sales_pct',
                     'kpi_value', CAST(CASE WHEN s.net_amt <> 0 THEN s.promo_net_amt / s.net_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'net of transactions with a promotion / net'),
        named_struct('kpi_name', 'avg_ticket',
                     'kpi_value', CAST(CASE WHEN s.txn_count > 0 THEN s.net_amt / s.txn_count END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'sum(net_amt) / sum(txn_count)')
    )) k
),

-- ===================================================================================== MARGIN
margin_base AS (
    SELECT
        ms.region_cd,
        ms.channel,
        sum(ms.net_sales_amt)                                        AS net_sales_amt,
        sum(ms.net_sales_amt - ms.returns_amt)                       AS margin_base_amt,
        sum(ms.gross_margin_amt)                                     AS gross_margin_amt,
        sum(ms.net_margin_amt)                                       AS net_margin_amt,
        sum(ms.promo_funding_amt)                                    AS promo_funding_amt,
        sum(ms.shrink_proxy_amt)                                     AS shrink_proxy_amt,
        sum(CASE WHEN ms.ly_net_margin_pct IS NOT NULL
                 THEN ms.ly_net_margin_pct * (ms.net_sales_amt - ms.returns_amt) END) AS ly_weighted_pct,
        sum(CASE WHEN ms.ly_net_margin_pct IS NOT NULL
                 THEN ms.net_sales_amt - ms.returns_amt END)         AS ly_weight
    FROM synth_mart.margin_summary ms
    JOIN closed_period cp
      ON (ms.fiscal_period_id = cp.fiscal_period_id)
    GROUP BY ms.region_cd, ms.channel
),

margin_levels AS (
    SELECT b.region_cd, b.channel, b.net_sales_amt, b.margin_base_amt, b.gross_margin_amt, b.net_margin_amt,
           b.promo_funding_amt, b.shrink_proxy_amt, b.ly_weighted_pct, b.ly_weight
    FROM margin_base b
    UNION ALL
    SELECT b.region_cd, 'ALL', sum(b.net_sales_amt), sum(b.margin_base_amt), sum(b.gross_margin_amt),
           sum(b.net_margin_amt), sum(b.promo_funding_amt), sum(b.shrink_proxy_amt), sum(b.ly_weighted_pct),
           sum(b.ly_weight)
    FROM margin_base b
    GROUP BY b.region_cd
    UNION ALL
    SELECT 'ALL', 'ALL', sum(b.net_sales_amt), sum(b.margin_base_amt), sum(b.gross_margin_amt),
           sum(b.net_margin_amt), sum(b.promo_funding_amt), sum(b.shrink_proxy_amt), sum(b.ly_weighted_pct),
           sum(b.ly_weight)
    FROM margin_base b
),

margin_kpis AS (
    SELECT
        'MARGIN'                                                     AS kpi_group,
        k.kpi_name,
        g.region_cd,
        g.channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.margin_summary',
            'window', 'CLOSED_PERIOD',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis)                                        AS kpi_detail
    FROM margin_levels g
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'finance_gross_margin_pct',
                     'kpi_value', CAST(CASE WHEN g.margin_base_amt <> 0
                                            THEN g.gross_margin_amt / g.margin_base_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'gross margin after returns and restocked cost'),
        named_struct('kpi_name', 'net_margin_pct',
                     'kpi_value', CAST(CASE WHEN g.margin_base_amt <> 0
                                            THEN g.net_margin_amt / g.margin_base_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(CASE WHEN g.ly_weight > 0 THEN g.ly_weighted_pct / g.ly_weight END AS DOUBLE),
                     'basis', 'net margin incl. supplier funding and shrink proxy'),
        named_struct('kpi_name', 'promo_funding_pct',
                     'kpi_value', CAST(CASE WHEN g.net_sales_amt <> 0
                                            THEN g.promo_funding_amt / g.net_sales_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'supplier funding / net sales'),
        named_struct('kpi_name', 'shrink_proxy_pct',
                     'kpi_value', CAST(CASE WHEN g.net_sales_amt <> 0
                                            THEN g.shrink_proxy_amt / g.net_sales_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'shrink proxy / net sales')
    )) k
),

-- ===================================================================================== CATEGORY
latest_week AS (
    SELECT max(w.week_start_dt) AS week_start_dt
    FROM synth_mart.weekly_category_performance w
    WHERE w.week_start_dt >= date_sub('${hivevar:report_dt}', 13)
      AND w.week_start_dt <= '${hivevar:report_dt}'
),

category_base AS (
    SELECT
        w.region_cd,
        w.channel,
        sum(w.net_amt)                                               AS net_amt,
        -- LY estimated back from the stored growth so this stays a single partition read
        sum(CASE WHEN w.yoy_growth_pct IS NOT NULL THEN w.net_amt END) AS comp_net_amt,
        sum(CASE WHEN w.yoy_growth_pct IS NOT NULL THEN w.net_amt / (1 + w.yoy_growth_pct / 100) END)
                                                                     AS comp_ly_net_amt,
        sum(w.promo_net_amt)                                         AS promo_net_amt,
        count(*)                                                     AS category_rows,
        sum(CASE WHEN w.yoy_growth_pct < 0 THEN 1 ELSE 0 END)        AS declining_rows
    FROM synth_mart.weekly_category_performance w
    JOIN latest_week lw
      ON (w.week_start_dt = lw.week_start_dt)
    WHERE w.week_start_dt >= date_sub('${hivevar:report_dt}', 13)
      AND w.week_start_dt <= '${hivevar:report_dt}'
    GROUP BY w.region_cd, w.channel
),

category_levels AS (
    SELECT b.region_cd, b.channel, b.net_amt, b.comp_net_amt, b.comp_ly_net_amt, b.promo_net_amt,
           b.category_rows, b.declining_rows
    FROM category_base b
    UNION ALL
    SELECT b.region_cd, 'ALL', sum(b.net_amt), sum(b.comp_net_amt), sum(b.comp_ly_net_amt), sum(b.promo_net_amt),
           sum(b.category_rows), sum(b.declining_rows)
    FROM category_base b
    GROUP BY b.region_cd
    UNION ALL
    SELECT 'ALL', 'ALL', sum(b.net_amt), sum(b.comp_net_amt), sum(b.comp_ly_net_amt), sum(b.promo_net_amt),
           sum(b.category_rows), sum(b.declining_rows)
    FROM category_base b
),

category_kpis AS (
    SELECT
        'CATEGORY'                                                   AS kpi_group,
        k.kpi_name,
        c.region_cd,
        c.channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.weekly_category_performance',
            'window', 'LATEST_WEEK',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis)                                        AS kpi_detail
    FROM category_levels c
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'category_yoy_growth_pct',
                     'kpi_value', CAST(CASE WHEN c.comp_ly_net_amt > 0
                                            THEN (c.comp_net_amt - c.comp_ly_net_amt) / c.comp_ly_net_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'week net vs LY week, categories with LY only'),
        named_struct('kpi_name', 'declining_category_pct',
                     'kpi_value', CAST(CASE WHEN c.category_rows > 0 THEN c.declining_rows / c.category_rows * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'category rows with negative yoy growth'),
        named_struct('kpi_name', 'promo_share_pct',
                     'kpi_value', CAST(CASE WHEN c.net_amt <> 0 THEN c.promo_net_amt / c.net_amt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'promo line net / net (USD)')
    )) k
),

-- ===================================================================================== INVENTORY
latest_inventory AS (
    SELECT max(h.snapshot_dt) AS snapshot_dt
    FROM synth_mart.inventory_health h
    WHERE h.snapshot_dt >= date_sub('${hivevar:report_dt}', 3)
      AND h.snapshot_dt <= '${hivevar:report_dt}'
),

inventory_base AS (
    SELECT /*+ MAPJOIN(st) */
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        count(*)                                                     AS positions,
        sum(CASE WHEN h.available_qty <= 0 THEN 1 ELSE 0 END)        AS stockout_positions,
        sum(CASE WHEN h.stockout_risk_band IN ('HIGH', 'CRITICAL') THEN 1 ELSE 0 END) AS at_risk_positions,
        sum(CASE WHEN h.overstock_flag THEN 1 ELSE 0 END)            AS overstock_positions,
        sum(CASE WHEN h.aged_inventory_flag THEN 1 ELSE 0 END)       AS aged_positions,
        sum(h.days_of_supply)                                        AS dos_sum,
        count(h.days_of_supply)                                      AS dos_cnt,
        sum(h.late_shipment_rate_90d)                                AS late_rate_sum,
        count(h.late_shipment_rate_90d)                              AS late_rate_cnt
    FROM synth_mart.inventory_health h
    JOIN latest_inventory li
      ON (h.snapshot_dt = li.snapshot_dt)
    LEFT OUTER JOIN synth_core.dim_store st
      ON (h.store_id = st.store_id)
    WHERE h.snapshot_dt >= date_sub('${hivevar:report_dt}', 3)
      AND h.snapshot_dt <= '${hivevar:report_dt}'
    GROUP BY coalesce(st.region_cd, 'UNK')
),

inventory_levels AS (
    SELECT b.region_cd, b.positions, b.stockout_positions, b.at_risk_positions, b.overstock_positions,
           b.aged_positions, b.dos_sum, b.dos_cnt, b.late_rate_sum, b.late_rate_cnt
    FROM inventory_base b
    UNION ALL
    SELECT 'ALL', sum(b.positions), sum(b.stockout_positions), sum(b.at_risk_positions), sum(b.overstock_positions),
           sum(b.aged_positions), sum(b.dos_sum), sum(b.dos_cnt), sum(b.late_rate_sum), sum(b.late_rate_cnt)
    FROM inventory_base b
),

inventory_kpis AS (
    SELECT
        'INVENTORY'                                                  AS kpi_group,
        k.kpi_name,
        i.region_cd,
        'ALL'                                                        AS channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.inventory_health',
            'window', 'LATEST_SNAPSHOT',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis,
            'denominator', CAST(i.positions AS STRING))              AS kpi_detail
    FROM inventory_levels i
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'stockout_rate_pct',
                     'kpi_value', CAST(CASE WHEN i.positions > 0 THEN i.stockout_positions / i.positions * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'positions with available_qty <= 0'),
        named_struct('kpi_name', 'stockout_risk_pct',
                     'kpi_value', CAST(CASE WHEN i.positions > 0 THEN i.at_risk_positions / i.positions * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'positions in risk band HIGH or CRITICAL'),
        named_struct('kpi_name', 'overstock_pct',
                     'kpi_value', CAST(CASE WHEN i.positions > 0 THEN i.overstock_positions / i.positions * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'positions flagged overstock'),
        named_struct('kpi_name', 'aged_inventory_pct',
                     'kpi_value', CAST(CASE WHEN i.positions > 0 THEN i.aged_positions / i.positions * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'positions flagged aged'),
        named_struct('kpi_name', 'avg_days_of_supply',
                     'kpi_value', CAST(CASE WHEN i.dos_cnt > 0 THEN i.dos_sum / i.dos_cnt END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'mean days_of_supply of positions with demand'),
        named_struct('kpi_name', 'late_shipment_rate_pct',
                     'kpi_value', CAST(CASE WHEN i.late_rate_cnt > 0 THEN i.late_rate_sum / i.late_rate_cnt * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'mean 90-day late shipment rate')
    )) k
),

-- ===================================================================================== CUSTOMER
latest_customer AS (
    SELECT max(c.snapshot_dt) AS snapshot_dt
    FROM synth_mart.customer_360 c
    WHERE c.snapshot_dt >= date_sub('${hivevar:report_dt}', 3)
      AND c.snapshot_dt <= '${hivevar:report_dt}'
),

customer_base AS (
    SELECT
        coalesce(c.region_cd, 'UNK')                                 AS region_cd,
        count(*)                                                     AS customers,
        sum(CASE WHEN c.churn_risk_band IN ('HIGH', 'CRITICAL') THEN 1 ELSE 0 END) AS high_risk_customers,
        sum(CASE WHEN c.churn_risk_band IS NOT NULL THEN 1 ELSE 0 END) AS scored_customers,
        sum(c.predicted_ltv_36m)                                     AS ltv_sum,
        count(c.predicted_ltv_36m)                                   AS ltv_cnt,
        sum(CASE WHEN c.marketing_opt_in THEN 1 ELSE 0 END)          AS opted_in_customers,
        sum(CASE WHEN c.rfm_segment IN ('CHAMPIONS', 'LOYAL') THEN 1 ELSE 0 END) AS core_customers
    FROM synth_mart.customer_360 c
    JOIN latest_customer lc
      ON (c.snapshot_dt = lc.snapshot_dt)
    WHERE c.snapshot_dt >= date_sub('${hivevar:report_dt}', 3)
      AND c.snapshot_dt <= '${hivevar:report_dt}'
    GROUP BY coalesce(c.region_cd, 'UNK')
),

customer_levels AS (
    SELECT b.region_cd, b.customers, b.high_risk_customers, b.scored_customers, b.ltv_sum, b.ltv_cnt,
           b.opted_in_customers, b.core_customers
    FROM customer_base b
    UNION ALL
    SELECT 'ALL', sum(b.customers), sum(b.high_risk_customers), sum(b.scored_customers), sum(b.ltv_sum),
           sum(b.ltv_cnt), sum(b.opted_in_customers), sum(b.core_customers)
    FROM customer_base b
),

customer_kpis AS (
    SELECT
        'CUSTOMER'                                                   AS kpi_group,
        k.kpi_name,
        u.region_cd,
        'ALL'                                                        AS channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.customer_360',
            'window', 'LATEST_SNAPSHOT',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis,
            'denominator', CAST(u.customers AS STRING))              AS kpi_detail
    FROM customer_levels u
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'active_customer_cnt',
                     'kpi_value', CAST(u.customers AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'customers in the latest customer_360 snapshot'),
        named_struct('kpi_name', 'churn_high_risk_pct',
                     'kpi_value', CAST(CASE WHEN u.scored_customers > 0
                                            THEN u.high_risk_customers / u.scored_customers * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'scored customers in churn band HIGH or CRITICAL'),
        named_struct('kpi_name', 'avg_predicted_ltv_36m',
                     'kpi_value', CAST(CASE WHEN u.ltv_cnt > 0 THEN u.ltv_sum / u.ltv_cnt END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'mean predicted 36-month LTV'),
        named_struct('kpi_name', 'marketing_opt_in_pct',
                     'kpi_value', CAST(CASE WHEN u.customers > 0 THEN u.opted_in_customers / u.customers * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'customers with marketing consent'),
        named_struct('kpi_name', 'core_customer_pct',
                     'kpi_value', CAST(CASE WHEN u.customers > 0 THEN u.core_customers / u.customers * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'RFM segment CHAMPIONS or LOYAL')
    )) k
),

-- ===================================================================================== PROMO
promo_base AS (
    SELECT
        p.region_cd,
        count(DISTINCT p.promo_id)                                   AS promo_cnt,
        sum(p.incremental_margin_amt)                                AS incremental_margin_amt,
        sum(p.supplier_funding_amt)                                  AS supplier_funding_amt,
        sum(p.discount_cost_amt)                                     AS discount_cost_amt,
        sum(p.incremental_units)                                     AS incremental_units,
        sum(p.baseline_units)                                        AS baseline_units,
        sum(CASE WHEN p.effectiveness_band IN ('HIGHLY_EFFECTIVE', 'EFFECTIVE') THEN 1 ELSE 0 END) AS effective_rows,
        sum(CASE WHEN p.effectiveness_band <> 'INSUFFICIENT_DATA' THEN 1 ELSE 0 END) AS rated_rows
    FROM synth_mart.promo_effectiveness p
    WHERE p.promo_end_month >= date_format(add_months('${hivevar:report_dt}', -1), 'yyyy-MM')
      AND p.promo_end_month <= date_format(CAST('${hivevar:report_dt}' AS DATE), 'yyyy-MM')
    GROUP BY p.region_cd
),

promo_levels AS (
    SELECT b.region_cd, b.promo_cnt, b.incremental_margin_amt, b.supplier_funding_amt, b.discount_cost_amt,
           b.incremental_units, b.baseline_units, b.effective_rows, b.rated_rows
    FROM promo_base b
    UNION ALL
    -- promo_cnt summed over regions counts a chain-wide promo once per region, acceptable for the tile
    SELECT 'ALL', sum(b.promo_cnt), sum(b.incremental_margin_amt), sum(b.supplier_funding_amt),
           sum(b.discount_cost_amt), sum(b.incremental_units), sum(b.baseline_units), sum(b.effective_rows),
           sum(b.rated_rows)
    FROM promo_base b
),

promo_kpis AS (
    SELECT
        'PROMO'                                                      AS kpi_group,
        k.kpi_name,
        q.region_cd,
        'ALL'                                                        AS channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_mart.promo_effectiveness',
            'window', 'PROMOS_ENDED_MTD_AND_PRIOR_MONTH',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis,
            'promo_cnt', CAST(q.promo_cnt AS STRING))                AS kpi_detail
    FROM promo_levels q
    LATERAL VIEW inline(array(
        -- same ROI definition as the promo mart: (incremental margin + supplier funding) / discount cost
        named_struct('kpi_name', 'promo_roi',
                     'kpi_value', CAST(CASE WHEN q.discount_cost_amt > 0
                                            THEN (q.incremental_margin_amt + q.supplier_funding_amt) / q.discount_cost_amt
                                       END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', '(incremental margin + funding) / discount cost'),
        named_struct('kpi_name', 'promo_uplift_pct',
                     'kpi_value', CAST(CASE WHEN q.baseline_units > 0 THEN q.incremental_units / q.baseline_units * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'incremental units / baseline units'),
        named_struct('kpi_name', 'effective_promo_pct',
                     'kpi_value', CAST(CASE WHEN q.rated_rows > 0 THEN q.effective_rows / q.rated_rows * 100 END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'rows in band EFFECTIVE or HIGHLY_EFFECTIVE')
    )) k
),

-- ===================================================================================== STORE
store_base AS (
    SELECT /*+ MAPJOIN(st) */
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        count(*)                                                     AS stores,
        sum(CASE WHEN st.is_comparable THEN f.net_sales_amt END)     AS comp_net_sales_amt,
        sum(CASE WHEN st.is_comparable AND f.comp_sales_growth_pct IS NOT NULL
                 THEN f.net_sales_amt / (1 + f.comp_sales_growth_pct / 100) END) AS comp_ly_net_sales_amt,
        sum(f.sales_per_sqft)                                        AS sales_per_sqft_sum,
        count(f.sales_per_sqft)                                      AS sales_per_sqft_cnt,
        sum(f.units_per_txn * f.txn_count)                           AS units,
        sum(f.txn_count)                                             AS txn_count
    FROM synth_features.store_performance_features f
    JOIN closed_period cp
      ON (f.fiscal_period_id = cp.fiscal_period_id)
    LEFT OUTER JOIN synth_core.dim_store st
      ON (f.store_id = st.store_id)
    GROUP BY coalesce(st.region_cd, 'UNK')
),

store_levels AS (
    SELECT b.region_cd, b.stores, b.comp_net_sales_amt, b.comp_ly_net_sales_amt, b.sales_per_sqft_sum,
           b.sales_per_sqft_cnt, b.units, b.txn_count
    FROM store_base b
    UNION ALL
    SELECT 'ALL', sum(b.stores), sum(b.comp_net_sales_amt), sum(b.comp_ly_net_sales_amt), sum(b.sales_per_sqft_sum),
           sum(b.sales_per_sqft_cnt), sum(b.units), sum(b.txn_count)
    FROM store_base b
),

store_kpis AS (
    SELECT
        'STORE'                                                      AS kpi_group,
        k.kpi_name,
        z.region_cd,
        'STORE'                                                      AS channel,
        k.kpi_value,
        k.kpi_value_ly,
        map('source_table', 'synth_features.store_performance_features',
            'window', 'CLOSED_PERIOD',
            'as_of_dt', '${hivevar:report_dt}',
            'basis', k.basis,
            'stores', CAST(z.stores AS STRING))                      AS kpi_detail
    FROM store_levels z
    LATERAL VIEW inline(array(
        named_struct('kpi_name', 'comp_sales_growth_pct',
                     'kpi_value', CAST(CASE WHEN z.comp_ly_net_sales_amt > 0
                                            THEN (z.comp_net_sales_amt - z.comp_ly_net_sales_amt) / z.comp_ly_net_sales_amt * 100
                                       END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'comparable stores, sales-weighted'),
        named_struct('kpi_name', 'avg_sales_per_sqft',
                     'kpi_value', CAST(CASE WHEN z.sales_per_sqft_cnt > 0 THEN z.sales_per_sqft_sum / z.sales_per_sqft_cnt END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'mean store sales per square foot'),
        named_struct('kpi_name', 'units_per_txn',
                     'kpi_value', CAST(CASE WHEN z.txn_count > 0 THEN z.units / z.txn_count END AS DOUBLE),
                     'kpi_value_ly', CAST(NULL AS DOUBLE),
                     'basis', 'units / transactions')
    )) k
),

all_kpis AS (
    SELECT * FROM sales_kpis
    UNION ALL SELECT * FROM margin_kpis
    UNION ALL SELECT * FROM category_kpis
    UNION ALL SELECT * FROM inventory_kpis
    UNION ALL SELECT * FROM customer_kpis
    UNION ALL SELECT * FROM promo_kpis
    UNION ALL SELECT * FROM store_kpis
)

SELECT
    a.kpi_group,
    a.kpi_name,
    a.region_cd,
    a.channel,
    a.kpi_value,
    a.kpi_value_ly,
    a.kpi_detail
FROM all_kpis a
WHERE a.region_cd IS NOT NULL;
