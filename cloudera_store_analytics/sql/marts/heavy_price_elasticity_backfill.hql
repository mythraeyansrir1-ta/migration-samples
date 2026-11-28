-- =====================================================================================================
-- heavy_price_elasticity_backfill.hql                                         ** HEAVY - ~20 h at prod volume **
--
-- Hive full-history backfill of synth_features.price_elasticity_features: own-price log-log elasticity per
-- sku x store cluster for every as_of_week in [start_dt, end_dt], with standard error, r-squared, promo lift
-- and the strongest substitute (cross elasticity inside the subcategory).
--
-- The weekly incremental writer is features/price_elasticity.py (PriceElasticityJob). This file rebuilds
-- history after a bridge rebuild (price_promo_bridge_backfill) or a model change, driven by
-- jobs/run_heavy_backfill.py --job price_elasticity_backfill in hive engine mode (config/heavy_jobs.yaml),
-- which calls it once per chunk of as_of weeks through beeline, and from oozie wf_heavy_backfill_weekly.
--
-- Production volumes and runtime (cluster: 60 workers x 16 vcores / 128 GB, queue root.synthmart.heavy
-- capped at 70 %):
--   synth_core.bridge_price_promo_daily   ~87B sku x store x day rows over 5 years (~48M rows per day)
--   synth_core.fact_sales_line            ~20B lines over 3 years used for weekly units
--   weekly observations (sku x cluster)   ~1.1B rows for 5 years, x52 after the as_of fan-out (~57B)
--   typical runtime 14-20 h for 5 years in 13-week chunks (stage 6 fan-out ~55 %, stage 8 cross ~20 %)
--   a single 13-week chunk: 70-95 minutes
--
-- Method (same as PriceElasticityJob.fit_log_log_elasticity, documented in docs/heavy_workloads.md):
--   ln(units) = a + b * ln(price) fitted by ordinary least squares from aggregated sums per as_of_week,
--   using the lookback_weeks weekly observations ending at as_of_week (no regr_* UDAFs in Hive 2.1):
--     Sxx = sum(x2) - sum(x)^2/n   Syy = sum(y2) - sum(y)^2/n   Sxy = sum(xy) - sum(x)sum(y)/n
--     b = Sxy / Sxx    r2 = Sxy^2 / (Sxx Syy)    se(b) = sqrt((Syy - b Sxy) / (n - 2) / Sxx)
--   promo_lift_pct = mean units in promo weeks / mean units in non-promo weeks - 1 (percent)
--   cross elasticity: ln(units_i) on ln(price_j) for the top substitutes j in the same subcategory, the
--   largest positive coefficient wins (substitutes have positive cross elasticity)
--   elasticity_band duplicates business_rules.elasticity_band (BR-13), keep them identical:
--     INVALID when no coefficient, r2 < 0.10, b > +0.25 or |b| > 10, else INELASTIC |b| < 0.8,
--     UNIT_ELASTIC 0.8-1.2, ELASTIC 1.2-3.0, HIGHLY_ELASTIC > 3.0
--
-- Scratch tables: synth_features.tmp_el_* (parquet, dropped at the end, also dropped up front so a failed
-- chunk can simply be re-run). They are not part of the table catalogue.
--
-- Stages: 0b snapshot of published rows -> 1 calendar -> 2 store clusters per week -> 3 weekly units ->
-- 4 weekly prices -> 4b category seasonality -> 5 valid observations (+ gate) -> 6 as_of fan-out and OLS ->
-- 7 cross elasticity -> 8 publish -> 9 chunk summary -> 10 drift report
--
-- Parameters (hivevar):
--   start_dt : first as_of_week to build (a Sunday), YYYY-MM-DD
--   end_dt   : last as_of_week to build (a Sunday), YYYY-MM-DD
-- Model constants (SET hivevar below, change them only together with PriceElasticityJob):
--   lookback_weeks 52, min_weeks_observed 12, min_distinct_prices 3, cross_candidates 10
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar start_dt=2023-10-01 --hivevar end_dt=2023-12-24 \
--           -f sql/marts/heavy_price_elasticity_backfill.hql
--
-- Change history:
--   2020-09-15  RDE-940   PN   initial version, own-price only, MR engine (60+ h for 3 years)
--   2021-03-09  RDE-1105  PN   Hive-on-Spark, weekly pre-aggregation by cluster, 13-week chunks
--   2021-11-30  RDE-1430  PN   OLS from sums replaces the per-sku Python TRANSFORM (5x faster)
--   2022-08-16  RDE-1735  KM   cross elasticity against top-10 substitutes per subcategory
--   2023-05-02  RDE-1940  PN   clearance-heavy weeks and price outliers excluded from the fit
--   2024-01-09  RDE-2266  PN   band thresholds aligned with business_rules BR-13 (ELASTIC up to 3.0)
-- =====================================================================================================

SET hivevar:lookback_weeks=52;
SET hivevar:min_weeks_observed=12;
SET hivevar:min_distinct_prices=3;
SET hivevar:cross_candidates=10;

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.heavy;
SET mapreduce.job.queuename=root.synthmart.heavy;
SET spark.executor.memory=20g;
SET spark.executor.memoryOverhead=4096;
SET spark.executor.cores=5;
SET spark.dynamicAllocation.enabled=true;
SET spark.dynamicAllocation.maxExecutors=130;
SET spark.shuffle.service.enabled=true;
SET spark.network.timeout=600s;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=2000;
SET hive.exec.max.dynamic.partitions.pernode=500;
SET hive.exec.compress.output=true;
SET hive.exec.compress.intermediate=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=805306368;
SET hive.optimize.skewjoin=true;
SET hive.skewjoin.key=2000000;
SET hive.groupby.skewindata=false;
SET hive.map.aggr=true;
SET hive.exec.reducers.bytes.per.reducer=1073741824;
SET hive.exec.reducers.max=3000;
SET hive.optimize.sort.dynamic.partition=true;
SET hive.strict.checks.cartesian.product=false;
SET hive.vectorized.execution.enabled=true;


-- -----------------------------------------------------------------------------------------------------
-- 0. Scratch tables left behind by a failed run of the same chunk.
-- -----------------------------------------------------------------------------------------------------
DROP TABLE IF EXISTS synth_features.tmp_el_weeks PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_store_cluster PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_weekly_units PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_weekly_price PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_obs PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_fit PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_cross PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_season PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_prior PURGE;


-- -----------------------------------------------------------------------------------------------------
-- 0b. Snapshot of what is published for the chunk today (normally the Spark incremental output). The
--     drift report at the end compares the rebuilt rows against it before anyone signs the backfill off.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_prior STORED AS PARQUET AS
SELECT
    pe.as_of_week,
    pe.sku_id,
    pe.store_cluster_id,
    pe.elasticity_coef,
    pe.elasticity_band,
    pe.weeks_observed
FROM synth_features.price_elasticity_features pe
WHERE pe.as_of_week >= '${hivevar:start_dt}'
  AND pe.as_of_week <= '${hivevar:end_dt}';


-- -----------------------------------------------------------------------------------------------------
-- 1. Calendar: the as_of weeks of this chunk and the observation weeks they need.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_weeks STORED AS PARQUET AS
SELECT
    date_format(d.calendar_date, 'yyyy-MM-dd')                       AS calendar_dt,
    date_format(d.week_start_date, 'yyyy-MM-dd')                     AS week_start_dt,
    d.fiscal_period_id,
    (d.week_start_date >= CAST('${hivevar:start_dt}' AS DATE)
     AND d.week_start_date <= CAST('${hivevar:end_dt}' AS DATE))     AS is_as_of_week,
    d.is_holiday
FROM synth_core.dim_date d
WHERE d.calendar_date >= CAST(date_sub('${hivevar:start_dt}', ${hivevar:lookback_weeks} * 7) AS DATE)
  AND d.calendar_date <= CAST(date_add('${hivevar:end_dt}', 6) AS DATE);


-- -----------------------------------------------------------------------------------------------------
-- 2. Store -> cluster per observation week. Clusters are assigned at fiscal period end
--    (store_performance_features). Weeks of a period that has no assignment yet (the current period, or
--    history before clustering started in FY2020) take the nearest assignment of that store: the last one
--    before, else the first one after. Stores never clustered get -1.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_store_cluster STORED AS PARQUET AS
SELECT
    g.store_id,
    g.week_start_dt,
    coalesce(g.cluster_before, g.cluster_after, -1)                  AS store_cluster_id
FROM (
    SELECT
        sw.store_id,
        sw.week_start_dt,
        last_value(spf.store_cluster_id, true) OVER (
            PARTITION BY sw.store_id ORDER BY sw.week_start_dt
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)        AS cluster_before,
        first_value(spf.store_cluster_id, true) OVER (
            PARTITION BY sw.store_id ORDER BY sw.week_start_dt
            ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)        AS cluster_after
    FROM (
        SELECT DISTINCT s.store_id, w.week_start_dt, w.fiscal_period_id
        FROM synth_core.dim_store s
        CROSS JOIN synth_features.tmp_el_weeks w
    ) sw
    LEFT OUTER JOIN synth_features.store_performance_features spf
      ON (spf.store_id = sw.store_id AND spf.fiscal_period_id = sw.fiscal_period_id)
) g;


-- -----------------------------------------------------------------------------------------------------
-- 3. Weekly units per sku x cluster from the sales lines (returns netted, same as PriceElasticityJob).
--    ~20B lines in, ~1.1B rows out for 5 years. dim_date and the store-week cluster map are map-joined.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_weekly_units STORED AS PARQUET AS
SELECT /*+ MAPJOIN(w, sc) */
    w.week_start_dt,
    f.sku_id,
    sc.store_cluster_id,
    sum(CASE WHEN f.is_return THEN -abs(f.qty) ELSE f.qty END)       AS units,
    sum(f.net_amt_usd)                                               AS net_amt_usd,
    count(DISTINCT f.store_id)                                       AS selling_stores
FROM synth_core.fact_sales_line f
JOIN synth_features.tmp_el_weeks w
  ON (f.sale_dt = w.calendar_dt)
JOIN synth_features.tmp_el_store_cluster sc
  ON (sc.store_id = f.store_id AND sc.week_start_dt = w.week_start_dt)
WHERE f.sale_dt >= date_sub('${hivevar:start_dt}', ${hivevar:lookback_weeks} * 7)
  AND f.sale_dt <= date_add('${hivevar:end_dt}', 6)
  AND f.channel = 'STORE'
GROUP BY w.week_start_dt, f.sku_id, sc.store_cluster_id;


-- -----------------------------------------------------------------------------------------------------
-- 4. Weekly shelf price per sku x cluster from the daily price/promo bridge. The price of a week is the
--    store-day average of the effective price, promo and clearance shares are store-day ratios.
--    This is the 87B-row scan of the job (~4 h for 5 years).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_weekly_price STORED AS PARQUET AS
SELECT /*+ MAPJOIN(w, sc) */
    w.week_start_dt,
    b.sku_id,
    sc.store_cluster_id,
    avg(b.effective_price)                                           AS avg_effective_price,
    avg(b.regular_price)                                             AS avg_regular_price,
    avg(CASE WHEN b.is_on_promo THEN 1.0 ELSE 0.0 END)               AS promo_day_share,
    avg(CASE WHEN b.is_clearance THEN 1.0 ELSE 0.0 END)              AS clearance_day_share,
    avg(coalesce(b.best_promo_discount_pct, 0))                      AS avg_promo_discount_pct,
    count(*)                                                         AS store_days
FROM synth_core.bridge_price_promo_daily b
JOIN synth_features.tmp_el_weeks w
  ON (b.calendar_dt = w.calendar_dt)
JOIN synth_features.tmp_el_store_cluster sc
  ON (sc.store_id = b.store_id AND sc.week_start_dt = w.week_start_dt)
WHERE b.calendar_dt >= date_sub('${hivevar:start_dt}', ${hivevar:lookback_weeks} * 7)
  AND b.calendar_dt <= date_add('${hivevar:end_dt}', 6)
  AND b.effective_price > 0
GROUP BY w.week_start_dt, b.sku_id, sc.store_cluster_id;


-- -----------------------------------------------------------------------------------------------------
-- 4b. Category seasonality. Without it the fit reads every Christmas peak at a stable price as "demand
--     does not react to price" and every January markdown as a strong reaction. The index of a week is the
--     category's level in the same week one year earlier relative to its trailing 52-week mean, clamped
--     to [0.5, 2.0]. Weeks without a full prior year in the chunk's range get 1.0 (no adjustment), so the
--     first year of a backfill fits on raw units - the Spark job has the same limitation (RDE-1940).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_season STORED AS PARQUET AS
WITH category_weeks AS (
    SELECT /*+ MAPJOIN(p) */
        u.week_start_dt,
        p.category_cd,
        u.store_cluster_id,
        sum(u.units)                                                 AS category_units
    FROM synth_features.tmp_el_weekly_units u
    JOIN synth_core.v_product_current p
      ON (u.sku_id = p.sku_id)
    WHERE u.units > 0
    GROUP BY u.week_start_dt, p.category_cd, u.store_cluster_id
),

relative_level AS (
    SELECT
        cw.week_start_dt,
        cw.category_cd,
        cw.store_cluster_id,
        cw.category_units,
        cw.category_units / avg(cw.category_units) OVER (
            PARTITION BY cw.category_cd, cw.store_cluster_id
            ORDER BY cw.week_start_dt
            ROWS BETWEEN 51 PRECEDING AND CURRENT ROW)               AS level_vs_trailing_year,
        count(*) OVER (
            PARTITION BY cw.category_cd, cw.store_cluster_id
            ORDER BY cw.week_start_dt
            ROWS BETWEEN 51 PRECEDING AND CURRENT ROW)               AS trailing_weeks
    FROM category_weeks cw
),

lagged AS (
    SELECT
        rl.*,
        LAG(rl.level_vs_trailing_year, 52) OVER (
            PARTITION BY rl.category_cd, rl.store_cluster_id ORDER BY rl.week_start_dt) AS ly_level,
        LAG(rl.trailing_weeks, 52) OVER (
            PARTITION BY rl.category_cd, rl.store_cluster_id ORDER BY rl.week_start_dt) AS ly_trailing_weeks,
        LAG(rl.week_start_dt, 52) OVER (
            PARTITION BY rl.category_cd, rl.store_cluster_id ORDER BY rl.week_start_dt) AS ly_week_start_dt
    FROM relative_level rl
)

SELECT
    lg.week_start_dt,
    lg.category_cd,
    lg.store_cluster_id,
    CASE
        -- LAG(52) only means "same week last year" when no week is missing in between
        WHEN lg.ly_level IS NULL OR lg.ly_trailing_weeks < 52
             OR lg.ly_week_start_dt <> date_format(date_sub(lg.week_start_dt, 364), 'yyyy-MM-dd')
            THEN 1.0
        ELSE greatest(0.5, least(2.0, lg.ly_level))
    END                                                              AS season_idx
FROM lagged lg;


-- -----------------------------------------------------------------------------------------------------
-- 5. Valid weekly observations. Dropped from the fit:
--      * weeks without sales or without a price (log undefined)
--      * clearance-heavy weeks (> 50 % of store-days on clearance) - exit pricing, not a demand response
--      * thin weeks sold in fewer than 3 stores of the cluster
--      * price outliers below 0.2x or above 3x the sku-cluster median (keying errors, RDE-1940)
--    x = ln(price), y = ln(units / season_idx).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_obs STORED AS PARQUET AS
SELECT
    j.week_start_dt,
    j.sku_id,
    j.store_cluster_id,
    j.units,
    j.price,
    j.promo_day_share,
    j.season_idx,
    ln(j.price)                                                      AS x,
    ln(j.units / j.season_idx)                                       AS y,
    (j.promo_day_share >= 0.5)                                       AS is_promo_week
FROM (
    SELECT /*+ MAPJOIN(pc) */
        u.week_start_dt,
        u.sku_id,
        u.store_cluster_id,
        CAST(u.units AS DOUBLE)                                      AS units,
        CAST(p.avg_effective_price AS DOUBLE)                        AS price,
        p.promo_day_share,
        p.clearance_day_share,
        u.selling_stores,
        coalesce(se.season_idx, 1.0)                                 AS season_idx,
        percentile_approx(CAST(p.avg_effective_price AS DOUBLE), 0.5, 1000)
            OVER (PARTITION BY u.sku_id, u.store_cluster_id)         AS median_price
    FROM synth_features.tmp_el_weekly_units u
    JOIN synth_features.tmp_el_weekly_price p
      ON (p.week_start_dt = u.week_start_dt
          AND p.sku_id = u.sku_id
          AND p.store_cluster_id = u.store_cluster_id)
    JOIN synth_core.v_product_current pc
      ON (u.sku_id = pc.sku_id)
    LEFT OUTER JOIN synth_features.tmp_el_season se
      ON (se.week_start_dt = u.week_start_dt
          AND se.category_cd = pc.category_cd
          AND se.store_cluster_id = u.store_cluster_id)
    WHERE u.units > 0
      AND p.avg_effective_price > 0
) j
WHERE j.clearance_day_share <= 0.5
  AND j.selling_stores >= 3
  AND j.price >= 0.2 * j.median_price
  AND j.price <= 3.0 * j.median_price;


-- Fail the chunk here (minutes in) rather than after the fan-out (hours in) when an upstream partition
-- was missing: an empty observation set or a cluster map without clusters means bridge or features were
-- not loaded for the range. assert_true raises and beeline exits non-zero.
SELECT
    assert_true(count(*) > 0)                                        AS observations_present,
    assert_true(sum(CASE WHEN o.store_cluster_id >= 0 THEN 1 ELSE 0 END) > 0) AS clusters_present,
    count(*)                                                         AS observation_rows,
    count(DISTINCT o.sku_id)                                         AS skus,
    round(avg(o.season_idx), 3)                                      AS avg_season_idx
FROM synth_features.tmp_el_obs o;


-- -----------------------------------------------------------------------------------------------------
-- 6. Fan-out to as_of weeks and OLS sums. Every observation belongs to the lookback_weeks as_of weeks
--    starting at its own week: posexplode(split(space(n - 1), ' ')) yields offsets 0..n-1 (Hive has no
--    range join before 2.2). Offsets that land outside the chunk are filtered by the join to tmp_el_weeks.
--    ~1.1B observations x 52 = ~57B exploded rows for 5 years - the dominant stage.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_fit STORED AS PARQUET AS
WITH exploded AS (
    SELECT /*+ MAPJOIN(aw) */
        aw.week_start_dt                                             AS as_of_week,
        ox.sku_id,
        ox.store_cluster_id,
        ox.x,
        ox.y,
        ox.price,
        ox.units,
        ox.is_promo_week
    FROM (
        SELECT
            o.sku_id, o.store_cluster_id, o.x, o.y, o.price, o.units, o.is_promo_week,
            date_format(date_add(o.week_start_dt, 7 * wk.week_offset), 'yyyy-MM-dd') AS candidate_as_of_week
        FROM synth_features.tmp_el_obs o
        LATERAL VIEW posexplode(split(space(${hivevar:lookback_weeks} - 1), ' ')) wk AS week_offset, unused
    ) ox
    JOIN (SELECT DISTINCT t.week_start_dt FROM synth_features.tmp_el_weeks t WHERE t.is_as_of_week) aw
      ON (aw.week_start_dt = ox.candidate_as_of_week)
),

sums AS (
    SELECT
        e.as_of_week,
        e.sku_id,
        e.store_cluster_id,
        count(*)                                                     AS n,
        sum(e.x)                                                     AS sx,
        sum(e.y)                                                     AS sy,
        sum(e.x * e.x)                                               AS sxx,
        sum(e.y * e.y)                                               AS syy,
        sum(e.x * e.y)                                               AS sxy,
        sum(e.price)                                                 AS sp,
        sum(e.price * e.price)                                       AS spp,
        count(DISTINCT round(e.price, 2))                            AS distinct_prices,
        sum(CASE WHEN e.is_promo_week THEN e.units ELSE 0 END)       AS promo_units,
        sum(CASE WHEN e.is_promo_week THEN 1 ELSE 0 END)             AS promo_weeks,
        sum(CASE WHEN e.is_promo_week THEN 0 ELSE e.units END)       AS base_units,
        sum(CASE WHEN e.is_promo_week THEN 0 ELSE 1 END)             AS base_weeks
    FROM exploded e
    GROUP BY e.as_of_week, e.sku_id, e.store_cluster_id
),

centred AS (
    SELECT
        s.*,
        s.sxx - s.sx * s.sx / s.n                                    AS cxx,
        s.syy - s.sy * s.sy / s.n                                    AS cyy,
        s.sxy - s.sx * s.sy / s.n                                    AS cxy
    FROM sums s
)

SELECT
    c.as_of_week,
    c.sku_id,
    c.store_cluster_id,
    CAST(c.n AS INT)                                                 AS weeks_observed,
    c.sp / c.n                                                       AS avg_price,
    CASE WHEN c.sp > 0 AND c.spp / c.n - pow(c.sp / c.n, 2) > 0
         THEN sqrt(c.spp / c.n - pow(c.sp / c.n, 2)) / (c.sp / c.n)
         ELSE 0.0 END                                                AS price_cv,
    c.distinct_prices,
    CASE WHEN c.n >= ${hivevar:min_weeks_observed}
              AND c.distinct_prices >= ${hivevar:min_distinct_prices}
              AND c.cxx > 1e-9
         THEN c.cxy / c.cxx END                                      AS elasticity_coef,
    CASE WHEN c.n >= ${hivevar:min_weeks_observed}
              AND c.distinct_prices >= ${hivevar:min_distinct_prices}
              AND c.cxx > 1e-9 AND c.n > 2
              AND (c.cyy - (c.cxy / c.cxx) * c.cxy) >= 0
         THEN sqrt((c.cyy - (c.cxy / c.cxx) * c.cxy) / (c.n - 2) / c.cxx) END AS elasticity_std_err,
    CASE WHEN c.n >= ${hivevar:min_weeks_observed}
              AND c.distinct_prices >= ${hivevar:min_distinct_prices}
              AND c.cxx > 1e-9 AND c.cyy > 1e-9
         THEN (c.cxy * c.cxy) / (c.cxx * c.cyy) END                  AS r_squared,
    CASE WHEN c.promo_weeks >= 2 AND c.base_weeks >= 4 AND c.base_units > 0
         THEN ((c.promo_units / c.promo_weeks) / (c.base_units / c.base_weeks) - 1) * 100 END
                                                                     AS promo_lift_pct
FROM centred c;


-- -----------------------------------------------------------------------------------------------------
-- 7. Cross elasticity against the strongest substitutes. Candidates are the top cross_candidates skus
--    by units of each subcategory x cluster over the chunk's observation range; every sku of the
--    subcategory is regressed on each candidate's price (week-aligned), fanned out to as_of weeks like
--    stage 6. A pair needs min_weeks_observed common weeks and price movement of the candidate.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_el_cross STORED AS PARQUET AS
WITH obs_sub AS (
    SELECT /*+ MAPJOIN(p) */
        o.week_start_dt,
        o.sku_id,
        o.store_cluster_id,
        o.x,
        o.y,
        o.units,
        p.subcategory_cd
    FROM synth_features.tmp_el_obs o
    JOIN synth_core.v_product_current p
      ON (o.sku_id = p.sku_id)
),

candidates AS (
    SELECT r.subcategory_cd, r.store_cluster_id, r.sku_id
    FROM (
        SELECT
            t.subcategory_cd,
            t.store_cluster_id,
            t.sku_id,
            ROW_NUMBER() OVER (PARTITION BY t.subcategory_cd, t.store_cluster_id
                               ORDER BY t.total_units DESC, t.sku_id) AS volume_rank
        FROM (
            SELECT os.subcategory_cd, os.store_cluster_id, os.sku_id, sum(os.units) AS total_units
            FROM obs_sub os
            GROUP BY os.subcategory_cd, os.store_cluster_id, os.sku_id
        ) t
    ) r
    WHERE r.volume_rank <= ${hivevar:cross_candidates}
),

aligned AS (
    -- own demand of sku i next to the price of candidate j in the same week and cluster
    SELECT /*+ MAPJOIN(c) */
        oi.week_start_dt,
        oi.sku_id                                                    AS sku_id,
        c.sku_id                                                     AS substitute_sku,
        oi.store_cluster_id,
        oi.y                                                         AS y_own,
        oj.x                                                         AS x_sub
    FROM obs_sub oi
    JOIN candidates c
      ON (c.subcategory_cd = oi.subcategory_cd AND c.store_cluster_id = oi.store_cluster_id)
    JOIN synth_features.tmp_el_obs oj
      ON (oj.sku_id = c.sku_id
          AND oj.store_cluster_id = oi.store_cluster_id
          AND oj.week_start_dt = oi.week_start_dt)
    WHERE c.sku_id <> oi.sku_id
),

cross_sums AS (
    SELECT /*+ MAPJOIN(aw) */
        aw.week_start_dt                                             AS as_of_week,
        ax.sku_id,
        ax.substitute_sku,
        ax.store_cluster_id,
        count(*)                                                     AS n,
        sum(ax.x_sub)                                                AS sx,
        sum(ax.y_own)                                                AS sy,
        sum(ax.x_sub * ax.x_sub)                                     AS sxx,
        sum(ax.x_sub * ax.y_own)                                     AS sxy
    FROM (
        SELECT
            a.sku_id, a.substitute_sku, a.store_cluster_id, a.x_sub, a.y_own,
            date_format(date_add(a.week_start_dt, 7 * wk.week_offset), 'yyyy-MM-dd') AS candidate_as_of_week
        FROM aligned a
        LATERAL VIEW posexplode(split(space(${hivevar:lookback_weeks} - 1), ' ')) wk AS week_offset, unused
    ) ax
    JOIN (SELECT DISTINCT t.week_start_dt FROM synth_features.tmp_el_weeks t WHERE t.is_as_of_week) aw
      ON (aw.week_start_dt = ax.candidate_as_of_week)
    GROUP BY aw.week_start_dt, ax.sku_id, ax.substitute_sku, ax.store_cluster_id
),

cross_fit AS (
    SELECT
        cs.as_of_week,
        cs.sku_id,
        cs.substitute_sku,
        cs.store_cluster_id,
        (cs.sxy - cs.sx * cs.sy / cs.n) / (cs.sxx - cs.sx * cs.sx / cs.n) AS cross_coef
    FROM cross_sums cs
    WHERE cs.n >= ${hivevar:min_weeks_observed}
      AND cs.sxx - cs.sx * cs.sx / cs.n > 1e-9
)

SELECT
    b.as_of_week,
    b.sku_id,
    b.store_cluster_id,
    b.substitute_sku                                                 AS cross_elasticity_top_sku,
    b.cross_coef                                                     AS cross_elasticity_coef
FROM (
    SELECT
        cf.*,
        ROW_NUMBER() OVER (PARTITION BY cf.as_of_week, cf.sku_id, cf.store_cluster_id
                           ORDER BY cf.cross_coef DESC, cf.substitute_sku) AS coef_rank
    FROM cross_fit cf
    WHERE cf.cross_coef > 0
) b
WHERE b.coef_rank = 1;


-- -----------------------------------------------------------------------------------------------------
-- 8. Publish. product_sk is the current version of the sku (the feature is keyed by sku for scoring).
--    The CASE below is business_rules.elasticity_band (BR-13) - change both together.
-- -----------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_features.price_elasticity_features PARTITION (as_of_week)
SELECT /*+ MAPJOIN(p) */
    p.product_sk,
    f.sku_id,
    p.category_cd,
    f.store_cluster_id,
    f.weeks_observed,
    CAST(f.avg_price AS DECIMAL(18,2))                               AS avg_price,
    CAST(f.price_cv AS DECIMAL(12,6))                                AS price_cv,
    f.elasticity_coef,
    f.elasticity_std_err,
    f.r_squared,
    f.promo_lift_pct,
    x.cross_elasticity_top_sku,
    x.cross_elasticity_coef,
    CASE
        WHEN f.elasticity_coef IS NULL                               THEN 'INVALID'
        WHEN f.r_squared IS NOT NULL AND f.r_squared < 0.10          THEN 'INVALID'
        WHEN f.elasticity_coef > 0.25                                THEN 'INVALID'
        WHEN abs(f.elasticity_coef) > 10.0                           THEN 'INVALID'
        WHEN abs(f.elasticity_coef) < 0.8                            THEN 'INELASTIC'
        WHEN abs(f.elasticity_coef) <= 1.2                           THEN 'UNIT_ELASTIC'
        WHEN abs(f.elasticity_coef) <= 3.0                           THEN 'ELASTIC'
        ELSE 'HIGHLY_ELASTIC'
    END                                                              AS elasticity_band,
    current_timestamp()                                              AS load_ts,
    f.as_of_week
FROM synth_features.tmp_el_fit f
JOIN synth_core.v_product_current p
  ON (f.sku_id = p.sku_id)
LEFT OUTER JOIN synth_features.tmp_el_cross x
  ON (x.as_of_week = f.as_of_week AND x.sku_id = f.sku_id AND x.store_cluster_id = f.store_cluster_id)
DISTRIBUTE BY f.as_of_week, pmod(hash(f.sku_id), 16);


-- -----------------------------------------------------------------------------------------------------
-- 9. Chunk summary for run_heavy_backfill.py (parsed from the beeline output into the resume state file).
-- -----------------------------------------------------------------------------------------------------
SELECT
    e.as_of_week,
    count(*)                                                         AS sku_cluster_rows,
    sum(CASE WHEN e.elasticity_band = 'INVALID' THEN 1 ELSE 0 END)   AS invalid_rows,
    round(percentile_approx(CASE WHEN e.elasticity_band <> 'INVALID' THEN e.elasticity_coef END, 0.5), 3)
                                                                     AS median_valid_coef,
    round(avg(e.r_squared), 3)                                       AS avg_r_squared,
    sum(CASE WHEN e.cross_elasticity_top_sku IS NOT NULL THEN 1 ELSE 0 END) AS rows_with_substitute
FROM synth_features.price_elasticity_features e
WHERE e.as_of_week >= '${hivevar:start_dt}'
  AND e.as_of_week <= '${hivevar:end_dt}'
GROUP BY e.as_of_week
ORDER BY e.as_of_week;


-- -----------------------------------------------------------------------------------------------------
-- 10. Drift report against the snapshot taken in 0b. Reviewed by the pricing analysts before the backfill
--     is announced: band changes above ~15 % of rows or a median coefficient shift above 0.2 usually mean
--     the bridge was rebuilt with a different price rule, not that customers changed.
-- -----------------------------------------------------------------------------------------------------
SELECT
    coalesce(nw.as_of_week, pr.as_of_week)                           AS as_of_week,
    sum(CASE WHEN nw.sku_id IS NOT NULL AND pr.sku_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
    sum(CASE WHEN pr.sku_id IS NULL THEN 1 ELSE 0 END)               AS new_rows,
    sum(CASE WHEN nw.sku_id IS NULL THEN 1 ELSE 0 END)               AS dropped_rows,
    sum(CASE WHEN nw.sku_id IS NOT NULL AND pr.sku_id IS NOT NULL
              AND nw.elasticity_band <> pr.elasticity_band THEN 1 ELSE 0 END) AS band_changed_rows,
    round(percentile_approx(abs(nw.elasticity_coef - pr.elasticity_coef), 0.5), 4) AS median_abs_coef_shift,
    round(percentile_approx(abs(nw.elasticity_coef - pr.elasticity_coef), 0.95), 4) AS p95_abs_coef_shift
FROM (
    SELECT e.as_of_week, e.sku_id, e.store_cluster_id, e.elasticity_coef, e.elasticity_band
    FROM synth_features.price_elasticity_features e
    WHERE e.as_of_week >= '${hivevar:start_dt}'
      AND e.as_of_week <= '${hivevar:end_dt}'
) nw
FULL OUTER JOIN synth_features.tmp_el_prior pr
  ON (pr.as_of_week = nw.as_of_week AND pr.sku_id = nw.sku_id AND pr.store_cluster_id = nw.store_cluster_id)
GROUP BY coalesce(nw.as_of_week, pr.as_of_week)
ORDER BY as_of_week;


DROP TABLE IF EXISTS synth_features.tmp_el_prior PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_cross PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_fit PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_obs PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_season PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_weekly_price PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_weekly_units PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_store_cluster PURGE;
DROP TABLE IF EXISTS synth_features.tmp_el_weeks PURGE;
