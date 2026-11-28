-- =====================================================================================================
-- mart_promo_effectiveness.hql                                         ** HEAVY in history mode - 18-22 h **
--
-- Promotion post-evaluation: baseline, uplift, incremental sales and margin, discount cost, supplier
-- funding, ROI, halo, cannibalisation, post-promotion dip and average price elasticity per
-- promotion x category x region -> synth_mart.promo_effectiveness (partition promo_end_month).
--
-- Two writers share the table:
--   * analytics/promo_effectiveness.py (PromoEffectivenessJob) - daily incremental, Spark
--   * this file - history mode, run by jobs/run_heavy_backfill.py --job promo_effectiveness_history
--     (config/heavy_jobs.yaml: engine hive, hivevars history_mode=true, chunk_unit month) through beeline,
--     and the incremental mode (history_mode=false) kept for the DR runbook.
-- Methodology changes must be made in both (estimate_baseline, estimate_halo, estimate_cannibalization,
-- post_promo_dip, compute_roi, classify_effectiveness in the Spark job).
--
-- Production volumes and runtime (cluster: 60 workers x 16 vcores / 128 GB, queue root.synthmart.heavy
-- capped at 70 %):
--   synth_core.dim_promotion            ~38k promotions over 5 years (~650 per month)
--   synth_core.bridge_price_promo_daily ~87B rows over 5 years, ~9 % of them on promotion
--   synth_core.fact_sales_line          ~33B lines over 5 years (baseline, promo, post and LY windows)
--   history mode, 5 years in monthly chunks: 18-22 h typical (footprint ~30 %, daily sales ~35 %, halo ~20 %)
--   one monthly chunk: 18-25 minutes. Incremental mode (45-day lookback): 50-70 minutes
--
-- Method (agreed with Pricing & Promotions, RDE-1480):
--   footprint     sku x store x day where the promotion is active in the price/promo bridge
--   baseline      average daily units of the sku at the store over baseline_weeks weeks ending
--                 baseline_gap_days before the start, counting only days without promotional sales,
--                 trimmed at mean + 3 sd, times a seasonality index from last year's category sales
--   uplift        (promo units - baseline units) / baseline units, percent
--   discount cost line discounts on lines tagged with the promotion, USD
--   funding       terms['supplier_funding_pct'] percent of the discount cost (100 when missing) for
--                 supplier-funded promotions, capped at budget_amt when terms['funding_capped'] = 'Y'
--   ROI           (incremental margin + supplier funding) / discount cost
--   halo          other-category spend in baskets with the promotion minus the same spend per basket in
--                 baseline baskets that held the promoted skus
--   cannibalised  sales lost by non-promoted skus of the same subcategory in the footprint stores
--   post dip      drop of daily units in the post_promo_days after the end against the baseline, percent
--   band          duplicates business_rules.effectiveness_band (BR-18), see stage 10
--   store-level outliers: sku x store rows in the top and bottom 5 % of uplift (NTILE 20) are excluded
--   from the roll-up when a promotion x category has at least 40 rows.
--
-- UDFs (synth-hive-udfs from ${hivevar:udf_jar}, platform team):
--   fiscal_period_of(date)   com.synthmart.hive.udf.FiscalPeriodUDF   period id of the promotion end
--   safe_div(num, den)       com.synthmart.hive.udf.SafeDivideUDF     NULL on zero / NULL denominator
--                                                                      (Hive 2.1 has no NULLIF)
--
-- Scratch tables: synth_features.tmp_pe_* (dropped up front and at the end, not part of the catalogue).
--
-- Parameters (hivevar):
--   run_dt       : run date, YYYY-MM-DD (incremental mode evaluates promotions that ended between
--                  run_dt - incremental_lookback_days and run_dt - post_promo_days)
--   history_mode : true = rebuild promotions ending in [start_dt, end_dt], false = incremental
--   start_dt     : first promotion end date of the chunk (history mode), YYYY-MM-DD, first day of a month
--   end_dt       : last promotion end date of the chunk (history mode), YYYY-MM-DD, last day of a month
--   udf_jar      : HDFS path of synth-hive-udfs
-- Model constants (SET hivevar below, keep in line with PromoEffectivenessJob):
--   baseline_weeks 8, baseline_gap_days 7, post_promo_days 14, max_promo_days 120,
--   min_baseline_days 14, incremental_lookback_days 45
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar run_dt=2024-01-15 --hivevar history_mode=true \
--           --hivevar start_dt=2023-11-01 --hivevar end_dt=2023-11-30 \
--           --hivevar udf_jar=hdfs://nameservice1/apps/synthmart/lib/synth-hive-udfs-1.8.2.jar \
--           -f sql/marts/mart_promo_effectiveness.hql
--
-- Change history:
--   2020-01-14  RDE-520   JT   initial version: uplift vs 4-week pre-period, chain level
--   2020-10-20  RDE-985   JT   footprint from bridge_price_promo_daily, per category x region
--   2021-04-06  RDE-1150  PN   seasonality index from LY category sales, outlier trimming
--   2021-12-07  RDE-1480  PN   halo, cannibalisation, post-promotion dip, ROI with supplier funding
--   2022-06-28  RDE-1680  KM   Spark incremental job becomes primary, this file = history mode
--   2023-04-18  RDE-1925  KM   months partially re-evaluated keep their other promotions (merge on rewrite)
--   2024-01-09  RDE-2266  PN   effectiveness bands aligned with business_rules BR-18
-- =====================================================================================================

ADD JAR ${hivevar:udf_jar};
CREATE TEMPORARY FUNCTION fiscal_period_of AS 'com.synthmart.hive.udf.FiscalPeriodUDF';
CREATE TEMPORARY FUNCTION safe_div AS 'com.synthmart.hive.udf.SafeDivideUDF';

SET hivevar:baseline_weeks=8;
SET hivevar:baseline_gap_days=7;
SET hivevar:post_promo_days=14;
SET hivevar:max_promo_days=120;
SET hivevar:min_baseline_days=14;
SET hivevar:incremental_lookback_days=45;

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.heavy;
SET mapreduce.job.queuename=root.synthmart.heavy;
SET spark.executor.memory=20g;
SET spark.executor.memoryOverhead=4096;
SET spark.executor.cores=5;
SET spark.dynamicAllocation.enabled=true;
SET spark.dynamicAllocation.maxExecutors=120;
SET spark.shuffle.service.enabled=true;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=200;
SET hive.exec.compress.output=true;
SET hive.exec.compress.intermediate=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=805306368;
SET hive.optimize.skewjoin=true;
SET hive.skewjoin.key=1000000;
SET hive.groupby.skewindata=false;
SET hive.exec.reducers.bytes.per.reducer=1073741824;
SET hive.exec.reducers.max=3000;
SET hive.strict.checks.cartesian.product=false;
SET hive.vectorized.execution.enabled=true;


-- -----------------------------------------------------------------------------------------------------
-- 0. Scratch tables left behind by a failed run.
-- -----------------------------------------------------------------------------------------------------
DROP TABLE IF EXISTS synth_features.tmp_pe_promos PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_footprint PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_promo_skus PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_daily PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_baseline PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_season PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_perf PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_cannibal PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_halo PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_elasticity PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_result PURGE;


-- -----------------------------------------------------------------------------------------------------
-- 1. Promotions in scope with their evaluation windows.
--    history_mode=true : promotions ending in [start_dt, end_dt]
--    history_mode=false: promotions whose post window has completed, ended in the incremental lookback
--    Evergreen promotions (> max_promo_days, mostly loyalty multipliers) have no meaningful baseline.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_promos STORED AS PARQUET AS
SELECT
    p.promo_id,
    p.promo_sk,
    p.promo_name,
    p.promo_type,
    p.discount_value,
    p.start_date,
    p.end_date,
    datediff(p.end_date, p.start_date) + 1                           AS promo_days,
    date_format(p.end_date, 'yyyy-MM')                               AS promo_end_month,
    fiscal_period_of(p.end_date)                                     AS promo_end_period_id,
    CAST(date_sub(p.start_date, ${hivevar:baseline_gap_days} + ${hivevar:baseline_weeks} * 7) AS DATE)
                                                                     AS baseline_start_date,
    CAST(date_sub(p.start_date, ${hivevar:baseline_gap_days} + 1) AS DATE) AS baseline_end_date,
    CAST(date_add(p.end_date, 1) AS DATE)                            AS post_start_date,
    CAST(date_add(p.end_date, ${hivevar:post_promo_days}) AS DATE)   AS post_end_date,
    p.funding_supplier_id,
    p.budget_amt,
    CASE WHEN p.funding_supplier_id IS NULL THEN 0.0
         ELSE coalesce(CAST(p.terms['supplier_funding_pct'] AS DOUBLE), 100.0) END AS funding_pct,
    (coalesce(upper(p.terms['funding_capped']), 'N') = 'Y')          AS funding_capped,
    p.is_chain_wide
FROM synth_core.dim_promotion p
WHERE datediff(p.end_date, p.start_date) + 1 BETWEEN 1 AND ${hivevar:max_promo_days}
  AND (
        ('${hivevar:history_mode}' = 'true'
         AND p.end_date >= CAST('${hivevar:start_dt}' AS DATE)
         AND p.end_date <= CAST('${hivevar:end_dt}' AS DATE))
     OR ('${hivevar:history_mode}' <> 'true'
         AND p.end_date >= CAST(date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days}) AS DATE)
         AND p.end_date <= CAST(date_sub('${hivevar:run_dt}', ${hivevar:post_promo_days}) AS DATE))
      );


-- -----------------------------------------------------------------------------------------------------
-- 2. Footprint: the sku x store x day cells where each promotion was active, from the bridge's
--    active_promo_ids array. is_best_offer tells whether this promotion set the shelf price that day
--    (stacked promotions: only the best one is applied at the till).
--    Partition window = earliest possible promo start .. latest end of the chunk (constant, pruned).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_footprint STORED AS PARQUET AS
SELECT /*+ MAPJOIN(pr) */
    pr.promo_id,
    bx.sku_id,
    bx.store_id,
    bx.calendar_dt,
    bx.regular_price,
    bx.effective_price,
    (bx.best_promo_id = pr.promo_id)                                 AS is_best_offer
FROM (
    SELECT
        b.sku_id, b.store_id, b.calendar_dt, b.regular_price, b.effective_price, b.best_promo_id,
        ap.active_promo_id
    FROM synth_core.bridge_price_promo_daily b
    LATERAL VIEW explode(b.active_promo_ids) ap AS active_promo_id
    WHERE b.calendar_dt >= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                                       date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})),
                                    ${hivevar:max_promo_days})
      AND b.calendar_dt <= if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}')
      AND b.is_on_promo = true
) bx
JOIN synth_features.tmp_pe_promos pr
  ON (pr.promo_id = bx.active_promo_id)
WHERE bx.calendar_dt >= date_format(pr.start_date, 'yyyy-MM-dd')
  AND bx.calendar_dt <= date_format(pr.end_date, 'yyyy-MM-dd');

-- promoted skus with their hierarchy, and the same-subcategory skus needed for cannibalisation
CREATE TABLE synth_features.tmp_pe_promo_skus STORED AS PARQUET AS
SELECT /*+ MAPJOIN(vp) */
    fp.promo_id,
    vp.sku_id,
    vp.category_cd,
    vp.subcategory_cd,
    max(CASE WHEN fp.sku_id = vp.sku_id THEN 1 ELSE 0 END)           AS is_promoted
FROM (SELECT DISTINCT f.promo_id, f.sku_id FROM synth_features.tmp_pe_footprint f) fp
JOIN synth_core.v_product_current own
  ON (own.sku_id = fp.sku_id)
JOIN synth_core.v_product_current vp
  ON (vp.subcategory_cd = own.subcategory_cd)
GROUP BY fp.promo_id, vp.sku_id, vp.category_cd, vp.subcategory_cd;


-- -----------------------------------------------------------------------------------------------------
-- 3. Daily sales of every sku that matters (promoted + same subcategory) over the full analysis window:
--    earliest baseline start .. latest post-window end. Split by the promotion the line was tagged with
--    (NULL = no promotion). Return lines are excluded - returns of promoted goods arrive weeks later and
--    belong to the return-rate analysis, not to the uplift.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_daily STORED AS PARQUET AS
SELECT /*+ MAPJOIN(ks) */
    f.sku_id,
    f.store_id,
    f.sale_dt,
    f.promo_id,
    sum(f.qty)                                                       AS units,
    sum(f.net_amt_usd)                                               AS net_usd,
    sum(f.margin_amt * f.fx_rate_to_usd)                             AS margin_usd,
    sum(f.line_discount_amt * f.fx_rate_to_usd)                      AS discount_usd
FROM synth_core.fact_sales_line f
JOIN (SELECT DISTINCT s.sku_id FROM synth_features.tmp_pe_promo_skus s) ks
  ON (f.sku_id = ks.sku_id)
WHERE f.sale_dt >= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                               date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})),
                            ${hivevar:max_promo_days} + ${hivevar:baseline_gap_days} + ${hivevar:baseline_weeks} * 7)
  AND f.sale_dt <= date_add(if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}'),
                            ${hivevar:post_promo_days})
  AND NOT f.is_return
  AND f.qty > 0
GROUP BY f.sku_id, f.store_id, f.sale_dt, f.promo_id;


-- -----------------------------------------------------------------------------------------------------
-- 4. Baselines per promotion x sku x footprint store, for promoted skus and their subcategory peers.
--    Days with promotional sales of the sku are not "clean" and leave the baseline. Zero-sales days have
--    no row in tmp_pe_daily, so the daily rate divides by clean calendar days, not by rows.
--    Clean sale days above mean + 3 sd (a bulk order, a data error) are trimmed.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_baseline STORED AS PARQUET AS
WITH targets AS (
    SELECT /*+ MAPJOIN(pr) */
        ps.promo_id,
        ps.sku_id,
        ps.category_cd,
        ps.subcategory_cd,
        ps.is_promoted,
        st.store_id,
        pr.baseline_start_date,
        pr.baseline_end_date
    FROM synth_features.tmp_pe_promo_skus ps
    JOIN (SELECT DISTINCT f.promo_id, f.store_id FROM synth_features.tmp_pe_footprint f) st
      ON (st.promo_id = ps.promo_id)
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = ps.promo_id)
),

window_days AS (
    SELECT
        t.promo_id, t.sku_id, t.store_id, t.category_cd, t.subcategory_cd, t.is_promoted,
        d.sale_dt,
        sum(d.units)                                                 AS units,
        sum(d.net_usd)                                               AS net_usd,
        sum(d.margin_usd)                                            AS margin_usd,
        max(CASE WHEN d.promo_id IS NOT NULL THEN 1 ELSE 0 END)      AS is_promo_day
    FROM targets t
    JOIN synth_features.tmp_pe_daily d
      ON (d.sku_id = t.sku_id AND d.store_id = t.store_id)
    WHERE d.sale_dt >= date_format(t.baseline_start_date, 'yyyy-MM-dd')
      AND d.sale_dt <= date_format(t.baseline_end_date, 'yyyy-MM-dd')
    GROUP BY t.promo_id, t.sku_id, t.store_id, t.category_cd, t.subcategory_cd, t.is_promoted, d.sale_dt
),

clean_stats AS (
    SELECT
        w.*,
        avg(CASE WHEN w.is_promo_day = 0 THEN w.units END)
            OVER (PARTITION BY w.promo_id, w.sku_id, w.store_id)     AS clean_avg_units,
        stddev_pop(CASE WHEN w.is_promo_day = 0 THEN w.units END)
            OVER (PARTITION BY w.promo_id, w.sku_id, w.store_id)     AS clean_sd_units
    FROM window_days w
),

summarised AS (
    SELECT
        c.promo_id, c.sku_id, c.store_id, c.category_cd, c.subcategory_cd, c.is_promoted,
        sum(c.is_promo_day)                                          AS promo_days_in_window,
        sum(CASE WHEN c.is_promo_day = 0 AND c.units > c.clean_avg_units + 3 * coalesce(c.clean_sd_units, 0)
                  AND c.clean_sd_units > 0 THEN 1 ELSE 0 END)        AS trimmed_days,
        sum(CASE WHEN c.is_promo_day = 0 AND NOT (c.units > c.clean_avg_units + 3 * coalesce(c.clean_sd_units, 0)
                  AND c.clean_sd_units > 0) THEN c.units ELSE 0 END) AS clean_units,
        sum(CASE WHEN c.is_promo_day = 0 THEN c.net_usd ELSE 0 END)  AS clean_net_usd,
        sum(CASE WHEN c.is_promo_day = 0 THEN c.margin_usd ELSE 0 END) AS clean_margin_usd,
        sum(CASE WHEN c.is_promo_day = 0 THEN c.units ELSE 0 END)    AS clean_units_untrimmed
    FROM clean_stats c
    GROUP BY c.promo_id, c.sku_id, c.store_id, c.category_cd, c.subcategory_cd, c.is_promoted
)

SELECT
    t.promo_id,
    t.sku_id,
    t.store_id,
    t.category_cd,
    t.subcategory_cd,
    t.is_promoted,
    ${hivevar:baseline_weeks} * 7 - coalesce(s.promo_days_in_window, 0) - coalesce(s.trimmed_days, 0)
                                                                     AS clean_days,
    coalesce(safe_div(s.clean_units,
                      ${hivevar:baseline_weeks} * 7 - s.promo_days_in_window - s.trimmed_days), 0.0)
                                                                     AS baseline_daily_units,
    safe_div(s.clean_net_usd, s.clean_units_untrimmed)               AS baseline_net_per_unit,
    safe_div(s.clean_margin_usd, s.clean_units_untrimmed)            AS baseline_margin_per_unit,
    (${hivevar:baseline_weeks} * 7 - coalesce(s.promo_days_in_window, 0) - coalesce(s.trimmed_days, 0)
        >= ${hivevar:min_baseline_days})                             AS is_baseline_reliable
FROM targets t
LEFT OUTER JOIN summarised s
  ON (s.promo_id = t.promo_id AND s.sku_id = t.sku_id AND s.store_id = t.store_id);


-- -----------------------------------------------------------------------------------------------------
-- 5. Seasonality index per promotion x category: last year's category units per day in the promotion
--    window over last year's units per day in the baseline window (same weekdays via
--    dim_date.same_day_ly_date), clamped to [0.5, 2.0]. 1.0 when last year has no sales (new category).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_season STORED AS PARQUET AS
WITH promo_categories AS (
    SELECT DISTINCT ps.promo_id, ps.category_cd
    FROM synth_features.tmp_pe_promo_skus ps
    WHERE ps.is_promoted = 1
),

window_calendar AS (
    -- every day of each promotion's baseline and promo window, with its LY day
    SELECT /*+ MAPJOIN(pr) */
        pr.promo_id,
        CASE WHEN d.calendar_date >= pr.start_date THEN 'PROMO' ELSE 'BASELINE' END AS window_cd,
        date_format(d.same_day_ly_date, 'yyyy-MM-dd')                AS ly_dt
    FROM synth_core.dim_date d
    CROSS JOIN synth_features.tmp_pe_promos pr
    WHERE d.calendar_date >= pr.baseline_start_date
      AND d.calendar_date <= pr.end_date
      AND (d.calendar_date <= pr.baseline_end_date OR d.calendar_date >= pr.start_date)
),

ly_category_daily AS (
    SELECT /*+ MAPJOIN(vp) */
        vp.category_cd,
        f.sale_dt,
        sum(f.qty)                                                   AS units
    FROM synth_core.fact_sales_line f
    JOIN synth_core.v_product_current vp
      ON (f.sku_id = vp.sku_id)
    WHERE f.sale_dt >= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                                   date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})),
                                364 + ${hivevar:max_promo_days} + ${hivevar:baseline_gap_days} + ${hivevar:baseline_weeks} * 7)
      AND f.sale_dt <= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}'), 364)
      AND NOT f.is_return
    GROUP BY vp.category_cd, f.sale_dt
)

SELECT
    pc.promo_id,
    pc.category_cd,
    CASE
        WHEN sum(CASE WHEN wc.window_cd = 'BASELINE' THEN coalesce(ly.units, 0) END) > 0
         AND sum(CASE WHEN wc.window_cd = 'PROMO' THEN coalesce(ly.units, 0) END) > 0
            THEN greatest(0.5, least(2.0,
                    (sum(CASE WHEN wc.window_cd = 'PROMO' THEN coalesce(ly.units, 0) END)
                        / sum(CASE WHEN wc.window_cd = 'PROMO' THEN 1 ELSE 0 END))
                  / (sum(CASE WHEN wc.window_cd = 'BASELINE' THEN coalesce(ly.units, 0) END)
                        / sum(CASE WHEN wc.window_cd = 'BASELINE' THEN 1 ELSE 0 END))))
        ELSE 1.0
    END                                                              AS season_idx
FROM promo_categories pc
JOIN window_calendar wc
  ON (wc.promo_id = pc.promo_id)
LEFT OUTER JOIN ly_category_daily ly
  ON (ly.category_cd = pc.category_cd AND ly.sale_dt = wc.ly_dt)
GROUP BY pc.promo_id, pc.category_cd;


-- -----------------------------------------------------------------------------------------------------
-- 6. Promotion-period performance per promotion x promoted sku x store: all units of the sku on active
--    footprint days (customers without a loyalty card or coupon buy at the promo price too, so the tag on
--    the line is not enough), the discount cost of lines tagged with this promotion, and the units of the
--    post window for the dip.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_perf STORED AS PARQUET AS
WITH promo_window AS (
    SELECT
        fp.promo_id,
        fp.sku_id,
        fp.store_id,
        count(DISTINCT fp.calendar_dt)                               AS days_active,
        sum(CASE WHEN fp.is_best_offer THEN 1 ELSE 0 END)            AS days_best_offer,
        sum(coalesce(d.units, 0))                                    AS promo_units,
        sum(coalesce(d.net_usd, 0))                                  AS promo_net_usd,
        sum(coalesce(d.margin_usd, 0))                               AS promo_margin_usd,
        sum(CASE WHEN d.promo_id = fp.promo_id THEN d.discount_usd ELSE 0 END) AS discount_cost_usd
    FROM synth_features.tmp_pe_footprint fp
    LEFT OUTER JOIN synth_features.tmp_pe_daily d
      ON (d.sku_id = fp.sku_id AND d.store_id = fp.store_id AND d.sale_dt = fp.calendar_dt)
    GROUP BY fp.promo_id, fp.sku_id, fp.store_id
),

post_window AS (
    SELECT /*+ MAPJOIN(pr) */
        pw.promo_id,
        pw.sku_id,
        pw.store_id,
        sum(d.units)                                                 AS post_units
    FROM (SELECT DISTINCT f.promo_id, f.sku_id, f.store_id FROM synth_features.tmp_pe_footprint f) pw
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = pw.promo_id)
    JOIN synth_features.tmp_pe_daily d
      ON (d.sku_id = pw.sku_id AND d.store_id = pw.store_id)
    WHERE d.sale_dt >= date_format(pr.post_start_date, 'yyyy-MM-dd')
      AND d.sale_dt <= date_format(pr.post_end_date, 'yyyy-MM-dd')
    GROUP BY pw.promo_id, pw.sku_id, pw.store_id
)

SELECT /*+ MAPJOIN(se) */
    w.promo_id,
    w.sku_id,
    w.store_id,
    b.category_cd,
    w.days_active,
    w.days_best_offer,
    w.promo_units,
    w.promo_net_usd,
    w.promo_margin_usd,
    w.discount_cost_usd,
    coalesce(pw.post_units, 0)                                       AS post_units,
    b.baseline_daily_units,
    b.baseline_net_per_unit,
    b.baseline_margin_per_unit,
    b.is_baseline_reliable,
    coalesce(se.season_idx, 1.0)                                     AS season_idx,
    b.baseline_daily_units * w.days_active * coalesce(se.season_idx, 1.0) AS baseline_units
FROM promo_window w
JOIN synth_features.tmp_pe_baseline b
  ON (b.promo_id = w.promo_id AND b.sku_id = w.sku_id AND b.store_id = w.store_id)
LEFT OUTER JOIN post_window pw
  ON (pw.promo_id = w.promo_id AND pw.sku_id = w.sku_id AND pw.store_id = w.store_id)
LEFT OUTER JOIN synth_features.tmp_pe_season se
  ON (se.promo_id = w.promo_id AND se.category_cd = b.category_cd);


-- -----------------------------------------------------------------------------------------------------
-- 7. Cannibalisation: non-promoted skus of the promoted subcategories in the footprint stores. Expected
--    units = own baseline x promo days x seasonality; only shortfalls count (a peer that sells more during
--    the promotion is not "negative cannibalisation"), valued at the peer's baseline net per unit.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_cannibal STORED AS PARQUET AS
WITH promo_store_days AS (
    SELECT DISTINCT f.promo_id, f.store_id, f.calendar_dt
    FROM synth_features.tmp_pe_footprint f
),

peer_actuals AS (
    SELECT
        b.promo_id,
        b.sku_id,
        b.store_id,
        b.category_cd,
        count(DISTINCT psd.calendar_dt)                              AS promo_store_days,
        sum(coalesce(d.units, 0))                                    AS peer_units,
        max(b.baseline_daily_units)                                  AS baseline_daily_units,
        max(b.baseline_net_per_unit)                                 AS baseline_net_per_unit,
        max(CASE WHEN b.is_baseline_reliable THEN 1 ELSE 0 END)      AS is_reliable
    FROM synth_features.tmp_pe_baseline b
    JOIN promo_store_days psd
      ON (psd.promo_id = b.promo_id AND psd.store_id = b.store_id)
    LEFT OUTER JOIN synth_features.tmp_pe_daily d
      ON (d.sku_id = b.sku_id AND d.store_id = b.store_id AND d.sale_dt = psd.calendar_dt)
    WHERE b.is_promoted = 0
    GROUP BY b.promo_id, b.sku_id, b.store_id, b.category_cd
)

SELECT /*+ MAPJOIN(se) */
    pa.promo_id,
    pa.sku_id,
    pa.store_id,
    pa.category_cd,
    pa.peer_units,
    pa.baseline_daily_units * pa.promo_store_days * coalesce(se.season_idx, 1.0) AS expected_units,
    greatest(pa.baseline_daily_units * pa.promo_store_days * coalesce(se.season_idx, 1.0) - pa.peer_units, 0)
        * coalesce(pa.baseline_net_per_unit, 0)                      AS cannibalized_net_usd
FROM peer_actuals pa
LEFT OUTER JOIN synth_features.tmp_pe_season se
  ON (se.promo_id = pa.promo_id AND se.category_cd = pa.category_cd)
WHERE pa.is_reliable = 1;


-- -----------------------------------------------------------------------------------------------------
-- 8. Halo: spend on OTHER categories in baskets that contain the promotion, against the same spend per
--    basket in baseline-window baskets that contained the promoted skus at regular price, per promotion
--    and store. Halo is a basket effect without a category of its own - stage 10 books it on the
--    promotion's main category (most promo units) in each region.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_halo STORED AS PARQUET AS
WITH promo_categories AS (
    SELECT DISTINCT ps.promo_id, ps.category_cd
    FROM synth_features.tmp_pe_promo_skus ps
    WHERE ps.is_promoted = 1
),

footprint_stores AS (
    SELECT DISTINCT f.promo_id, f.store_id FROM synth_features.tmp_pe_footprint f
),

txn_lines AS (
    SELECT /*+ MAPJOIN(vp) */
        l.txn_id,
        l.store_id,
        l.sale_dt,
        l.sku_id,
        vp.category_cd,
        l.promo_id,
        l.net_amt_usd
    FROM synth_core.fact_sales_line l
    JOIN synth_core.v_product_current vp
      ON (l.sku_id = vp.sku_id)
    LEFT SEMI JOIN (SELECT DISTINCT fs.store_id FROM footprint_stores fs) sx
      ON (l.store_id = sx.store_id)
    WHERE l.sale_dt >= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                                   date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})),
                                ${hivevar:max_promo_days} + ${hivevar:baseline_gap_days} + ${hivevar:baseline_weeks} * 7)
      AND l.sale_dt <= if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}')
      AND NOT l.is_return
),

promo_baskets AS (
    SELECT DISTINCT tl.promo_id, tl.store_id, tl.txn_id
    FROM txn_lines tl
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = tl.promo_id)
    WHERE tl.sale_dt >= date_format(pr.start_date, 'yyyy-MM-dd')
      AND tl.sale_dt <= date_format(pr.end_date, 'yyyy-MM-dd')
),

baseline_baskets AS (
    SELECT DISTINCT ps.promo_id, tl.store_id, tl.txn_id
    FROM txn_lines tl
    JOIN synth_features.tmp_pe_promo_skus ps
      ON (ps.sku_id = tl.sku_id AND ps.is_promoted = 1)
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = ps.promo_id)
    JOIN footprint_stores fs
      ON (fs.promo_id = ps.promo_id AND fs.store_id = tl.store_id)
    WHERE tl.promo_id IS NULL
      AND tl.sale_dt >= date_format(pr.baseline_start_date, 'yyyy-MM-dd')
      AND tl.sale_dt <= date_format(pr.baseline_end_date, 'yyyy-MM-dd')
),

basket_spend AS (
    SELECT
        bk.basket_kind,
        bk.promo_id,
        bk.store_id,
        bk.txn_id,
        sum(CASE WHEN pc.category_cd IS NULL THEN tl.net_amt_usd ELSE 0 END) AS other_category_net_usd
    FROM (
        SELECT 'PROMO' AS basket_kind, p.promo_id, p.store_id, p.txn_id FROM promo_baskets p
        UNION ALL
        SELECT 'BASELINE' AS basket_kind, b.promo_id, b.store_id, b.txn_id FROM baseline_baskets b
    ) bk
    JOIN txn_lines tl
      ON (tl.txn_id = bk.txn_id)
    LEFT OUTER JOIN promo_categories pc
      ON (pc.promo_id = bk.promo_id AND pc.category_cd = tl.category_cd)
    GROUP BY bk.basket_kind, bk.promo_id, bk.store_id, bk.txn_id
)

SELECT
    bs.promo_id,
    bs.store_id,
    sum(CASE WHEN bs.basket_kind = 'PROMO' THEN 1 ELSE 0 END)        AS promo_baskets,
    sum(CASE WHEN bs.basket_kind = 'PROMO' THEN bs.other_category_net_usd ELSE 0 END) AS promo_other_net_usd,
    safe_div(sum(CASE WHEN bs.basket_kind = 'BASELINE' THEN bs.other_category_net_usd ELSE 0 END),
             sum(CASE WHEN bs.basket_kind = 'BASELINE' THEN 1 ELSE 0 END)) AS baseline_other_net_per_basket,
    sum(CASE WHEN bs.basket_kind = 'PROMO' THEN bs.other_category_net_usd ELSE 0 END)
      - sum(CASE WHEN bs.basket_kind = 'PROMO' THEN 1 ELSE 0 END)
        * coalesce(safe_div(sum(CASE WHEN bs.basket_kind = 'BASELINE' THEN bs.other_category_net_usd ELSE 0 END),
                            sum(CASE WHEN bs.basket_kind = 'BASELINE' THEN 1 ELSE 0 END)), 0)
                                                                     AS halo_net_usd
FROM basket_spend bs
GROUP BY bs.promo_id, bs.store_id;


-- -----------------------------------------------------------------------------------------------------
-- 9. Average own-price elasticity of the promoted skus: latest as_of_week on or before the promotion
--    start (at most 13 weeks old), weighted over clusters by weeks observed, INVALID fits left out.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_elasticity STORED AS PARQUET AS
SELECT
    r.promo_id,
    r.sku_id,
    sum(r.elasticity_coef * r.weeks_observed) / sum(r.weeks_observed) AS sku_elasticity
FROM (
    SELECT /*+ MAPJOIN(pr) */
        pr.promo_id,
        e.sku_id,
        e.store_cluster_id,
        e.elasticity_coef,
        e.weeks_observed,
        ROW_NUMBER() OVER (PARTITION BY pr.promo_id, e.sku_id, e.store_cluster_id
                           ORDER BY e.as_of_week DESC)               AS recency
    FROM synth_features.price_elasticity_features e
    JOIN (SELECT DISTINCT ps.promo_id, ps.sku_id FROM synth_features.tmp_pe_promo_skus ps WHERE ps.is_promoted = 1) psk
      ON (psk.sku_id = e.sku_id)
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = psk.promo_id)
    WHERE e.as_of_week >= date_sub(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                                      date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})),
                                   ${hivevar:max_promo_days} + 91)
      AND e.as_of_week <= if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}')
      AND e.as_of_week <= date_format(pr.start_date, 'yyyy-MM-dd')
      AND e.as_of_week >= date_format(date_sub(pr.start_date, 91), 'yyyy-MM-dd')
      AND e.elasticity_band <> 'INVALID'
      AND e.weeks_observed > 0
) r
WHERE r.recency = 1
GROUP BY r.promo_id, r.sku_id;


-- -----------------------------------------------------------------------------------------------------
-- 10. Roll-up to promotion x category x region.
--     * sku x store outliers (NTILE 20 of uplift, top and bottom tile) are left out when the promotion x
--       category has at least 40 rows - one store with a mis-scanned pallet otherwise sets the result
--     * supplier funding is capped per promotion, the scale factor applies to every slice
--     * halo goes to the promotion's main category in each region, cannibalisation to the peers' category
--     * effectiveness_band = business_rules.effectiveness_band (BR-18):
--         HIGHLY_EFFECTIVE roi >= 2.0 and uplift >= 25, EFFECTIVE roi >= 1.25 and uplift >= 10,
--         MARGINAL roi >= 1.0 or uplift >= 5, INEFFECTIVE otherwise, INSUFFICIENT_DATA when roi or
--         uplift is missing
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_pe_result STORED AS PARQUET AS
WITH perf_ranked AS (
    SELECT /*+ MAPJOIN(st) */
        p.*,
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        el.sku_elasticity,
        NTILE(20) OVER (PARTITION BY p.promo_id, p.category_cd
                        ORDER BY coalesce(safe_div(p.promo_units - p.baseline_units, p.baseline_units), 0.0))
                                                                     AS uplift_tile,
        count(*) OVER (PARTITION BY p.promo_id, p.category_cd)       AS category_rows
    FROM synth_features.tmp_pe_perf p
    LEFT OUTER JOIN synth_core.dim_store st
      ON (st.store_id = p.store_id)
    LEFT OUTER JOIN synth_features.tmp_pe_elasticity el
      ON (el.promo_id = p.promo_id AND el.sku_id = p.sku_id)
),

rolled AS (
    SELECT
        r.promo_id,
        r.category_cd,
        r.region_cd,
        max(r.days_active)                                           AS promo_days,
        sum(r.baseline_units)                                        AS baseline_units,
        sum(r.promo_units)                                           AS promo_units,
        sum(r.baseline_units * coalesce(r.baseline_net_per_unit, 0)) AS baseline_net_usd,
        sum(r.promo_net_usd)                                         AS promo_net_usd,
        sum(r.baseline_units * coalesce(r.baseline_margin_per_unit, 0)) AS baseline_margin_usd,
        sum(r.promo_margin_usd)                                      AS promo_margin_usd,
        sum(r.discount_cost_usd)                                     AS discount_cost_usd,
        sum(r.post_units)                                            AS post_units,
        sum(r.baseline_daily_units)                                  AS baseline_daily_units,
        sum(CASE WHEN r.is_baseline_reliable THEN r.promo_units ELSE 0 END) AS reliable_promo_units,
        sum(CASE WHEN r.sku_elasticity IS NOT NULL THEN r.sku_elasticity * r.promo_units END) AS elasticity_weighted,
        sum(CASE WHEN r.sku_elasticity IS NOT NULL THEN r.promo_units END) AS elasticity_weight
    FROM perf_ranked r
    WHERE r.category_rows < 40
       OR (r.uplift_tile > 1 AND r.uplift_tile < 20)
    GROUP BY r.promo_id, r.category_cd, r.region_cd
),

funding_scale AS (
    SELECT
        pr.promo_id,
        pr.funding_pct,
        CASE
            WHEN pr.funding_capped AND pr.budget_amt IS NOT NULL
                 AND sum(rl.discount_cost_usd) * pr.funding_pct / 100 > pr.budget_amt
                THEN pr.budget_amt / (sum(rl.discount_cost_usd) * pr.funding_pct / 100)
            ELSE 1.0
        END                                                          AS cap_factor
    FROM synth_features.tmp_pe_promos pr
    JOIN rolled rl
      ON (rl.promo_id = pr.promo_id)
    GROUP BY pr.promo_id, pr.funding_pct, pr.funding_capped, pr.budget_amt
),

cannibal_rollup AS (
    SELECT /*+ MAPJOIN(st) */
        c.promo_id,
        c.category_cd,
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        sum(c.cannibalized_net_usd)                                  AS cannibalization_net_usd
    FROM synth_features.tmp_pe_cannibal c
    LEFT OUTER JOIN synth_core.dim_store st
      ON (st.store_id = c.store_id)
    GROUP BY c.promo_id, c.category_cd, coalesce(st.region_cd, 'UNK')
),

halo_rollup AS (
    SELECT /*+ MAPJOIN(st) */
        h.promo_id,
        coalesce(st.region_cd, 'UNK')                                AS region_cd,
        sum(h.halo_net_usd)                                          AS halo_net_usd
    FROM synth_features.tmp_pe_halo h
    LEFT OUTER JOIN synth_core.dim_store st
      ON (st.store_id = h.store_id)
    GROUP BY h.promo_id, coalesce(st.region_cd, 'UNK')
),

main_category AS (
    SELECT m.promo_id, m.region_cd, m.category_cd
    FROM (
        SELECT
            rl.promo_id, rl.region_cd, rl.category_cd,
            ROW_NUMBER() OVER (PARTITION BY rl.promo_id, rl.region_cd
                               ORDER BY rl.promo_units DESC, rl.category_cd) AS unit_rank
        FROM rolled rl
    ) m
    WHERE m.unit_rank = 1
),

measured AS (
    SELECT
        rl.promo_id,
        pr.promo_name,
        pr.promo_type,
        rl.category_cd,
        rl.region_cd,
        pr.promo_end_month,
        rl.promo_days,
        rl.baseline_units,
        rl.promo_units,
        rl.promo_units - rl.baseline_units                           AS incremental_units,
        CASE WHEN rl.baseline_units > 0 AND rl.reliable_promo_units >= 0.5 * rl.promo_units
             THEN (rl.promo_units - rl.baseline_units) / rl.baseline_units * 100 END AS uplift_pct,
        rl.baseline_net_usd,
        rl.promo_net_usd,
        rl.promo_net_usd - rl.baseline_net_usd                       AS incremental_net_usd,
        rl.promo_margin_usd - rl.baseline_margin_usd                 AS incremental_margin_usd,
        rl.discount_cost_usd,
        rl.discount_cost_usd * pr.funding_pct / 100 * coalesce(fs.cap_factor, 1.0) AS supplier_funding_usd,
        CASE WHEN mc.category_cd IS NOT NULL THEN coalesce(hr.halo_net_usd, 0) ELSE 0 END AS halo_net_usd,
        coalesce(cr.cannibalization_net_usd, 0)                      AS cannibalization_net_usd,
        CASE WHEN rl.baseline_daily_units > 0
             THEN (rl.baseline_daily_units - rl.post_units / ${hivevar:post_promo_days})
                  / rl.baseline_daily_units * 100 END                AS post_promo_dip_pct,
        safe_div(rl.elasticity_weighted, rl.elasticity_weight)       AS avg_elasticity
    FROM rolled rl
    JOIN synth_features.tmp_pe_promos pr
      ON (pr.promo_id = rl.promo_id)
    LEFT OUTER JOIN funding_scale fs
      ON (fs.promo_id = rl.promo_id)
    LEFT OUTER JOIN main_category mc
      ON (mc.promo_id = rl.promo_id AND mc.region_cd = rl.region_cd AND mc.category_cd = rl.category_cd)
    LEFT OUTER JOIN halo_rollup hr
      ON (hr.promo_id = rl.promo_id AND hr.region_cd = rl.region_cd)
    LEFT OUTER JOIN cannibal_rollup cr
      ON (cr.promo_id = rl.promo_id AND cr.category_cd = rl.category_cd AND cr.region_cd = rl.region_cd)
)

SELECT
    ms.promo_id,
    ms.promo_name,
    ms.promo_type,
    ms.category_cd,
    ms.region_cd,
    CAST(ms.promo_days AS INT)                                       AS promo_days,
    ms.baseline_units,
    CAST(ms.promo_units AS BIGINT)                                   AS promo_units,
    ms.incremental_units,
    ms.uplift_pct,
    CAST(ms.baseline_net_usd AS DECIMAL(18,2))                       AS baseline_net_amt,
    CAST(ms.promo_net_usd AS DECIMAL(18,2))                          AS promo_net_amt,
    CAST(ms.incremental_net_usd AS DECIMAL(18,2))                    AS incremental_net_amt,
    CAST(ms.incremental_margin_usd AS DECIMAL(18,2))                 AS incremental_margin_amt,
    CAST(ms.discount_cost_usd AS DECIMAL(18,2))                      AS discount_cost_amt,
    CAST(ms.supplier_funding_usd AS DECIMAL(18,2))                   AS supplier_funding_amt,
    safe_div(ms.incremental_margin_usd + ms.supplier_funding_usd, ms.discount_cost_usd) AS roi,
    CAST(ms.halo_net_usd AS DECIMAL(18,2))                           AS halo_net_amt,
    CAST(ms.cannibalization_net_usd AS DECIMAL(18,2))                AS cannibalization_net_amt,
    ms.post_promo_dip_pct,
    ms.avg_elasticity,
    CASE
        WHEN safe_div(ms.incremental_margin_usd + ms.supplier_funding_usd, ms.discount_cost_usd) IS NULL
             OR ms.uplift_pct IS NULL                                                       THEN 'INSUFFICIENT_DATA'
        WHEN safe_div(ms.incremental_margin_usd + ms.supplier_funding_usd, ms.discount_cost_usd) >= 2.0
             AND ms.uplift_pct >= 25.0                                                      THEN 'HIGHLY_EFFECTIVE'
        WHEN safe_div(ms.incremental_margin_usd + ms.supplier_funding_usd, ms.discount_cost_usd) >= 1.25
             AND ms.uplift_pct >= 10.0                                                      THEN 'EFFECTIVE'
        WHEN safe_div(ms.incremental_margin_usd + ms.supplier_funding_usd, ms.discount_cost_usd) >= 1.0
             OR ms.uplift_pct >= 5.0                                                        THEN 'MARGINAL'
        ELSE 'INEFFECTIVE'
    END                                                              AS effectiveness_band,
    ms.promo_end_month
FROM measured ms;


-- -----------------------------------------------------------------------------------------------------
-- 11. Publish. Rewriting a promo_end_month partition must not drop promotions of that month that were
--     not evaluated in this run (incremental windows and chunk edges cut months), so the rows already
--     published for the affected months are carried over for every promotion outside tmp_pe_promos,
--     with their original load_ts (RDE-1925).
-- -----------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_mart.promo_effectiveness PARTITION (promo_end_month)
SELECT
    u.promo_id,
    u.promo_name,
    u.promo_type,
    u.category_cd,
    u.region_cd,
    u.promo_days,
    u.baseline_units,
    u.promo_units,
    u.incremental_units,
    u.uplift_pct,
    u.baseline_net_amt,
    u.promo_net_amt,
    u.incremental_net_amt,
    u.incremental_margin_amt,
    u.discount_cost_amt,
    u.supplier_funding_amt,
    u.roi,
    u.halo_net_amt,
    u.cannibalization_net_amt,
    u.post_promo_dip_pct,
    u.avg_elasticity,
    u.effectiveness_band,
    coalesce(u.prior_load_ts, current_timestamp())                   AS load_ts,
    u.promo_end_month
FROM (
    SELECT
        r.promo_id, r.promo_name, r.promo_type, r.category_cd, r.region_cd, r.promo_days, r.baseline_units,
        r.promo_units, r.incremental_units, r.uplift_pct, r.baseline_net_amt, r.promo_net_amt,
        r.incremental_net_amt, r.incremental_margin_amt, r.discount_cost_amt, r.supplier_funding_amt, r.roi,
        r.halo_net_amt, r.cannibalization_net_amt, r.post_promo_dip_pct, r.avg_elasticity,
        r.effectiveness_band, CAST(NULL AS TIMESTAMP) AS prior_load_ts, r.promo_end_month
    FROM synth_features.tmp_pe_result r

    UNION ALL

    SELECT
        e.promo_id, e.promo_name, e.promo_type, e.category_cd, e.region_cd, e.promo_days, e.baseline_units,
        e.promo_units, e.incremental_units, e.uplift_pct, e.baseline_net_amt, e.promo_net_amt,
        e.incremental_net_amt, e.incremental_margin_amt, e.discount_cost_amt, e.supplier_funding_amt, e.roi,
        e.halo_net_amt, e.cannibalization_net_amt, e.post_promo_dip_pct, e.avg_elasticity,
        e.effectiveness_band, e.load_ts AS prior_load_ts, e.promo_end_month
    FROM synth_mart.promo_effectiveness e
    LEFT SEMI JOIN (SELECT DISTINCT p.promo_end_month FROM synth_features.tmp_pe_promos p) am
      ON (e.promo_end_month = am.promo_end_month)
    LEFT OUTER JOIN synth_features.tmp_pe_promos evaluated
      ON (evaluated.promo_id = e.promo_id)
    WHERE e.promo_end_month >= date_format(if('${hivevar:history_mode}' = 'true', '${hivevar:start_dt}',
                                              date_sub('${hivevar:run_dt}', ${hivevar:incremental_lookback_days})), 'yyyy-MM')
      AND e.promo_end_month <= date_format(if('${hivevar:history_mode}' = 'true', '${hivevar:end_dt}', '${hivevar:run_dt}'), 'yyyy-MM')
      AND evaluated.promo_id IS NULL
) u
DISTRIBUTE BY u.promo_end_month;


-- -----------------------------------------------------------------------------------------------------
-- 12. Chunk summary (run_heavy_backfill.py resume file, promo team review): bands per month and the share
--     of promoted units whose baseline was reliable.
-- -----------------------------------------------------------------------------------------------------
SELECT
    r.promo_end_month,
    r.effectiveness_band,
    count(DISTINCT r.promo_id)                                       AS promotions,
    count(*)                                                         AS result_rows,
    round(sum(r.incremental_net_amt), 2)                             AS incremental_net_amt,
    round(safe_div(sum(r.incremental_margin_amt) + sum(r.supplier_funding_amt), sum(r.discount_cost_amt)), 3)
                                                                     AS pooled_roi,
    round(avg(r.post_promo_dip_pct), 2)                              AS avg_post_promo_dip_pct
FROM synth_features.tmp_pe_result r
GROUP BY r.promo_end_month, r.effectiveness_band
ORDER BY r.promo_end_month, r.effectiveness_band;


DROP TABLE IF EXISTS synth_features.tmp_pe_result PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_elasticity PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_halo PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_cannibal PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_perf PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_season PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_baseline PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_daily PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_promo_skus PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_footprint PURGE;
DROP TABLE IF EXISTS synth_features.tmp_pe_promos PURGE;
