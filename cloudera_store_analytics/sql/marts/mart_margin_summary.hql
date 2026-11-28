-- =====================================================================================================
-- mart_margin_summary.hql
--
-- Builds synth_mart.margin_summary for one fiscal period: gross-to-net margin walk by region x store format
-- x department x category x channel, in USD.
--
-- Runs from oozie wf_marts_reporting_daily behind the period-end decision, and again on demand by Finance
-- (run_marts.py --sql marts/mart_margin_summary.hql) when a period is re-opened. Read by
-- analytics/margin_analysis.py (margin bridge), reporting/finance_margin_report.py, mart_exec_kpi_dashboard.hql.
--
-- Sources : synth_core.v_sales_enriched      sales lines (net, discount, cost)
--           synth_core.fact_returns          refunds and restocked cost, with dim_product / dim_store
--           synth_core.dim_promotion         supplier-funded promotions (funding_supplier_id, terms, budget)
--           synth_core.dim_supplier          only active suppliers accrue funding
--           synth_core.fact_inventory_daily  shrink proxy (unexplained pipeline drops)
--           synth_mart.margin_summary        same period last year, for ly_net_margin_pct
-- Target  : synth_mart.margin_summary, partition fiscal_period_id (static)
--
-- Margin walk (agreed with FP&A, RDE-1260):
--   gross_sales_amt  - discount_amt                         = net_sales_amt   (sale lines only, POS return
--                                                                              lines are covered by fact_returns)
--   net_sales_amt - returns_amt - (cogs_amt - restocked cost) = gross_margin_amt
--   gross_margin_amt + promo_funding_amt - shrink_proxy_amt   = net_margin_amt
--   *_pct are percentages of (net_sales_amt - returns_amt).
--   margin_bps_change = (net_margin_pct - ly_net_margin_pct) in basis points.
--
-- Supplier funding: promotions with a funding_supplier_id accrue terms['supplier_funding_pct'] percent of the
-- line discounts (100 when the term is missing), capped per promotion at budget_amt when
-- terms['funding_capped'] = 'Y'. Suppliers flagged inactive in the ERP accrue nothing (claims are written off).
--
-- Shrink proxy: per store x sku x day, the drop of the inventory pipeline (on hand + in transit + on order)
-- that is not explained by units sold, valued at unit cost. Receipts only move units between the pipeline
-- buckets, new POs raise it, so a drop larger than sales is loss, damage or a cancelled PO. It overstates
-- shrink for cancelled POs - the reason it is called a proxy. Online DC positions book to channel WEB.
--
-- Parameters (hivevar):
--   fiscal_period_id : period to build, e.g. FY2023P11
--   period_start_dt  : first day of the period, YYYY-MM-DD (dim_date.fiscal_period_start_date)
--   period_end_dt    : last day of the period, YYYY-MM-DD (dim_date.fiscal_period_end_date)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar fiscal_period_id=FY2023P11 --hivevar period_start_dt=2023-11-26 \
--           --hivevar period_end_dt=2023-12-30 -f sql/marts/mart_margin_summary.hql
--
-- Runtime: 40-70 minutes on root.synthmart.etl, dominated by the shrink proxy (~10B inventory positions
-- per 5-week period).
--
-- Change history:
--   2019-08-12  RDE-262   RB   initial version (gross margin only)
--   2020-10-06  RDE-978   RB   returns and restocked cost
--   2021-07-13  RDE-1260  KM   supplier funding and shrink proxy, FP&A margin walk
--   2022-01-25  RDE-1530  KM   funding cap per promotion (terms funding_capped)
--   2022-11-08  RDE-1820  AS   LY from the published mart partition instead of recomputing LY
--   2023-10-17  RDE-2140  PN   inactive suppliers excluded from funding accrual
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
SET hive.optimize.skewjoin=true;
SET hive.skewjoin.key=1000000;
SET hive.exec.parallel=true;
SET hive.vectorized.execution.enabled=true;
SET hive.exec.reducers.bytes.per.reducer=536870912;
-- the tie-out at the end crosses two single-row aggregates
SET hive.strict.checks.cartesian.product=false;
SET spark.executor.memory=16g;
SET spark.executor.memoryOverhead=3072;
SET spark.executor.cores=5;
SET spark.dynamicAllocation.maxExecutors=60;


WITH sales AS (
    SELECT
        v.region_cd,
        v.store_format,
        v.dept_cd,
        v.category_cd,
        v.channel,
        v.promo_sk,
        v.promo_id,
        sum(v.gross_amt * v.fx_rate_to_usd)                          AS gross_sales_amt,
        sum((v.line_discount_amt + v.allocated_txn_discount_amt) * v.fx_rate_to_usd) AS discount_amt,
        sum(v.line_discount_amt * v.fx_rate_to_usd)                  AS line_discount_usd,
        sum(v.net_amt_usd)                                           AS net_sales_amt,
        sum(v.cost_amt * v.fx_rate_to_usd)                           AS cogs_amt
    FROM synth_core.v_sales_enriched v
    WHERE v.sale_dt >= '${hivevar:period_start_dt}'
      AND v.sale_dt <= '${hivevar:period_end_dt}'
      AND NOT v.is_return
    GROUP BY v.region_cd, v.store_format, v.dept_cd, v.category_cd, v.channel, v.promo_sk, v.promo_id
),

funded_promos AS (
    SELECT /*+ MAPJOIN(su) */
        pr.promo_sk,
        pr.promo_id,
        pr.funding_supplier_id,
        pr.budget_amt,
        coalesce(CAST(pr.terms['supplier_funding_pct'] AS DOUBLE), 100.0) AS funding_pct,
        (coalesce(upper(pr.terms['funding_capped']), 'N') = 'Y')     AS is_capped
    FROM synth_core.dim_promotion pr
    JOIN synth_core.dim_supplier su
      ON (pr.funding_supplier_id = su.supplier_id)
    WHERE pr.funding_supplier_id IS NOT NULL
      AND su.active_flag = true
      AND pr.start_date <= CAST('${hivevar:period_end_dt}' AS DATE)
      AND pr.end_date >= CAST('${hivevar:period_start_dt}' AS DATE)
),

funding_raw AS (
    SELECT
        s.region_cd, s.store_format, s.dept_cd, s.category_cd, s.channel,
        s.promo_id,
        fp.budget_amt,
        fp.is_capped,
        s.line_discount_usd * fp.funding_pct / 100                   AS funding_uncapped
    FROM sales s
    JOIN funded_promos fp
      ON (s.promo_sk = fp.promo_sk)
),

funding AS (
    -- the cap applies to the promotion as a whole, scale every slice of a capped promo by the same factor
    SELECT
        f.region_cd, f.store_format, f.dept_cd, f.category_cd, f.channel,
        f.funding_uncapped
            * CASE
                  WHEN f.is_capped AND f.budget_amt IS NOT NULL AND f.promo_total > f.budget_amt AND f.promo_total > 0
                      THEN f.budget_amt / f.promo_total
                  ELSE 1.0
              END                                                    AS promo_funding_amt
    FROM (
        SELECT
            fr.*,
            sum(fr.funding_uncapped) OVER (PARTITION BY fr.promo_id) AS promo_total
        FROM funding_raw fr
    ) f
),

returns_period AS (
    SELECT /*+ MAPJOIN(p, st) */
        st.region_cd,
        st.store_format,
        p.dept_cd,
        p.category_cd,
        r.channel,
        sum(r.refund_amt_usd)                                        AS returns_amt,
        -- restocked goods reverse their cost of goods; PIM unit costs are USD
        sum(CASE WHEN r.restock_flag THEN r.return_qty * p.unit_cost ELSE 0 END) AS restocked_cost_amt
    FROM synth_core.fact_returns r
    JOIN synth_core.dim_product p
      ON (r.product_sk = p.product_sk)
    JOIN synth_core.dim_store st
      ON (r.store_sk = st.store_sk)
    WHERE r.return_dt >= '${hivevar:period_start_dt}'
      AND r.return_dt <= '${hivevar:period_end_dt}'
    GROUP BY st.region_cd, st.store_format, p.dept_cd, p.category_cd, r.channel
),

units_sold AS (
    SELECT
        v.store_id,
        v.sku_id,
        v.sale_dt,
        sum(v.qty)                                                   AS units
    FROM synth_core.v_sales_enriched v
    WHERE v.sale_dt >= '${hivevar:period_start_dt}'
      AND v.sale_dt <= '${hivevar:period_end_dt}'
      AND NOT v.is_return
    GROUP BY v.store_id, v.sku_id, v.sale_dt
),

pipeline AS (
    -- one extra day in front so the first period day has a previous position
    SELECT
        i.store_sk,
        i.store_id,
        i.product_sk,
        i.sku_id,
        i.snapshot_dt,
        i.on_hand_qty + i.in_transit_qty + i.on_order_qty            AS pipeline_qty,
        LAG(i.on_hand_qty + i.in_transit_qty + i.on_order_qty) OVER (
            PARTITION BY i.store_sk, i.product_sk
            ORDER BY i.snapshot_dt
        )                                                            AS prev_pipeline_qty
    FROM synth_core.fact_inventory_daily i
    WHERE i.snapshot_dt >= date_sub('${hivevar:period_start_dt}', 1)
      AND i.snapshot_dt <= '${hivevar:period_end_dt}'
),

shrink AS (
    SELECT /*+ MAPJOIN(p, st) */
        st.region_cd,
        st.store_format,
        p.dept_cd,
        p.category_cd,
        CASE WHEN st.store_format = 'ONLINE_DC' THEN 'WEB' ELSE 'STORE' END AS channel,
        sum(greatest(pl.prev_pipeline_qty - pl.pipeline_qty - coalesce(us.units, 0), 0) * p.unit_cost)
                                                                     AS shrink_proxy_amt
    FROM pipeline pl
    JOIN synth_core.dim_product p
      ON (pl.product_sk = p.product_sk)
    JOIN synth_core.dim_store st
      ON (pl.store_sk = st.store_sk)
    LEFT OUTER JOIN units_sold us
      ON (us.store_id = pl.store_id AND us.sku_id = pl.sku_id AND us.sale_dt = pl.snapshot_dt)
    WHERE pl.snapshot_dt >= '${hivevar:period_start_dt}'
      AND pl.prev_pipeline_qty IS NOT NULL
    GROUP BY st.region_cd, st.store_format, p.dept_cd, p.category_cd,
             CASE WHEN st.store_format = 'ONLINE_DC' THEN 'WEB' ELSE 'STORE' END
),

components AS (
    SELECT s.region_cd, s.store_format, s.dept_cd, s.category_cd, s.channel,
           s.gross_sales_amt, s.discount_amt, s.net_sales_amt, s.cogs_amt,
           CAST(0 AS DOUBLE) AS returns_amt, CAST(0 AS DOUBLE) AS restocked_cost_amt,
           CAST(0 AS DOUBLE) AS promo_funding_amt, CAST(0 AS DOUBLE) AS shrink_proxy_amt
    FROM sales s
    UNION ALL
    SELECT r.region_cd, r.store_format, r.dept_cd, r.category_cd, r.channel,
           0, 0, 0, 0, r.returns_amt, r.restocked_cost_amt, 0, 0
    FROM returns_period r
    UNION ALL
    SELECT f.region_cd, f.store_format, f.dept_cd, f.category_cd, f.channel,
           0, 0, 0, 0, 0, 0, f.promo_funding_amt, 0
    FROM funding f
    UNION ALL
    SELECT h.region_cd, h.store_format, h.dept_cd, h.category_cd, h.channel,
           0, 0, 0, 0, 0, 0, 0, h.shrink_proxy_amt
    FROM shrink h
),

walk AS (
    SELECT
        coalesce(c.region_cd, 'UNK')                                 AS region_cd,
        coalesce(c.store_format, 'UNKNOWN')                          AS store_format,
        coalesce(c.dept_cd, 'D00')                                   AS dept_cd,
        coalesce(c.category_cd, 'C0000')                             AS category_cd,
        c.channel,
        sum(c.gross_sales_amt)                                       AS gross_sales_amt,
        sum(c.discount_amt)                                          AS discount_amt,
        sum(c.net_sales_amt)                                         AS net_sales_amt,
        sum(c.returns_amt)                                           AS returns_amt,
        sum(c.cogs_amt) - sum(c.restocked_cost_amt)                  AS cogs_amt,
        sum(c.promo_funding_amt)                                     AS promo_funding_amt,
        sum(c.shrink_proxy_amt)                                      AS shrink_proxy_amt
    FROM components c
    GROUP BY coalesce(c.region_cd, 'UNK'), coalesce(c.store_format, 'UNKNOWN'),
             coalesce(c.dept_cd, 'D00'), coalesce(c.category_cd, 'C0000'), c.channel
),

margins AS (
    SELECT
        w.*,
        w.net_sales_amt - w.returns_amt - w.cogs_amt                 AS gross_margin_amt,
        w.net_sales_amt - w.returns_amt - w.cogs_amt + w.promo_funding_amt - w.shrink_proxy_amt
                                                                     AS net_margin_amt,
        w.net_sales_amt - w.returns_amt                              AS margin_base_amt
    FROM walk w
),

last_year AS (
    -- FY2023P11 -> FY2022P11, constant expression so the partition is pruned
    SELECT
        l.region_cd, l.store_format, l.dept_cd, l.category_cd, l.channel,
        l.net_margin_pct                                             AS ly_net_margin_pct
    FROM synth_mart.margin_summary l
    WHERE l.fiscal_period_id = concat('FY',
                                      CAST(CAST(substr('${hivevar:fiscal_period_id}', 3, 4) AS INT) - 1 AS STRING),
                                      substr('${hivevar:fiscal_period_id}', 7))
)

INSERT OVERWRITE TABLE synth_mart.margin_summary PARTITION (fiscal_period_id = '${hivevar:fiscal_period_id}')
SELECT
    m.region_cd,
    m.store_format,
    m.dept_cd,
    m.category_cd,
    m.channel,
    CAST(m.gross_sales_amt AS DECIMAL(18,2))                         AS gross_sales_amt,
    CAST(m.discount_amt AS DECIMAL(18,2))                            AS discount_amt,
    CAST(m.net_sales_amt AS DECIMAL(18,2))                           AS net_sales_amt,
    CAST(m.returns_amt AS DECIMAL(18,2))                             AS returns_amt,
    CAST(m.cogs_amt AS DECIMAL(18,2))                                AS cogs_amt,
    CAST(m.gross_margin_amt AS DECIMAL(18,2))                        AS gross_margin_amt,
    CAST(CASE WHEN m.margin_base_amt = 0 THEN NULL ELSE m.gross_margin_amt / m.margin_base_amt * 100 END
         AS DECIMAL(9,4))                                            AS gross_margin_pct,
    CAST(m.promo_funding_amt AS DECIMAL(18,2))                       AS promo_funding_amt,
    CAST(m.shrink_proxy_amt AS DECIMAL(18,2))                        AS shrink_proxy_amt,
    CAST(m.net_margin_amt AS DECIMAL(18,2))                          AS net_margin_amt,
    CAST(CASE WHEN m.margin_base_amt = 0 THEN NULL ELSE m.net_margin_amt / m.margin_base_amt * 100 END
         AS DECIMAL(9,4))                                            AS net_margin_pct,
    ly.ly_net_margin_pct,
    CAST(round((CASE WHEN m.margin_base_amt = 0 THEN NULL ELSE m.net_margin_amt / m.margin_base_amt * 100 END
                - ly.ly_net_margin_pct) * 100) AS INT)               AS margin_bps_change,
    current_timestamp()                                              AS load_ts
FROM margins m
LEFT OUTER JOIN last_year ly
  ON (ly.region_cd = m.region_cd
      AND ly.store_format = m.store_format
      AND ly.dept_cd = m.dept_cd
      AND ly.category_cd = m.category_cd
      AND ly.channel = m.channel);


-- -----------------------------------------------------------------------------------------------------
-- Tie-out for the Finance sign-off mail: period net sales in the mart against the sales fact (USD).
-- FP&A expects the difference to be exactly the POS return lines excluded above.
-- -----------------------------------------------------------------------------------------------------
SELECT
    '${hivevar:fiscal_period_id}'                                    AS fiscal_period_id,
    mart.net_sales_amt                                               AS mart_net_sales_amt,
    fct.sale_net_usd                                                 AS fact_sale_net_usd,
    fct.return_line_net_usd                                          AS fact_return_line_net_usd,
    mart.net_sales_amt - fct.sale_net_usd                            AS unexplained_diff,
    mart.net_margin_amt                                              AS mart_net_margin_amt,
    mart.row_cnt                                                     AS mart_row_cnt
FROM (
    SELECT sum(ms.net_sales_amt) AS net_sales_amt, sum(ms.net_margin_amt) AS net_margin_amt, count(*) AS row_cnt
    FROM synth_mart.margin_summary ms
    WHERE ms.fiscal_period_id = '${hivevar:fiscal_period_id}'
) mart
CROSS JOIN (
    SELECT
        sum(CASE WHEN f.is_return THEN 0 ELSE f.net_amt_usd END)     AS sale_net_usd,
        sum(CASE WHEN f.is_return THEN f.net_amt_usd ELSE 0 END)     AS return_line_net_usd
    FROM synth_core.fact_sales_line f
    WHERE f.sale_dt >= '${hivevar:period_start_dt}'
      AND f.sale_dt <= '${hivevar:period_end_dt}'
) fct;
