-- =====================================================================================================
-- heavy_basket_affinity_history.hql                                           ** HEAVY - ~26 h at prod volume **
--
-- Hive full-history mode of the market basket pipeline: rebuilds synth_features.basket_affinity_pairs for
-- every fiscal period between start_dt and end_dt from the sales lines - support, confidence, lift and
-- conviction for sku pairs bought in the same transaction, per store cluster, both directions.
--
-- The rolling writer is features/basket_affinity.py (BasketAffinityJob, last 13 periods, Spark). This file
-- is the history path (3 years after a catalogue re-mapping, or when the cluster model changes), run by
-- jobs/run_heavy_backfill.py --job basket_affinity_history in hive engine mode, one chunk of fiscal periods
-- per beeline call (config/heavy_jobs.yaml: chunk_unit fiscal_period, chunk_size 3), and by oozie
-- wf_heavy_backfill_weekly on Saturday 18:00.
--
-- Production volumes and runtime (cluster: 60 workers x 16 vcores / 128 GB, queue root.synthmart.heavy
-- capped at 70 %):
--   synth_core.fact_sales_line     ~20B lines for 3 years (39 fiscal periods), ~4.3B baskets
--   candidate pairs                ~50B before the support threshold, ~1.9B pair rows kept
--   typical runtime 22-31 h for 3 years (documented 26 h): pair generation ~60 %, basket build ~20 %
--   one 3-period chunk: 1.9-2.6 h
--   peak shuffle per chunk ~9 TB, keep 25 TB free in /yarn/nm local dirs across the cluster
--
-- Method (identical to BasketAffinityJob.compute_affinity_metrics):
--   basket            = distinct skus of one sale transaction (returns and pharmacy lines excluded),
--                       baskets with fewer than basket_min_size or more than basket_max_size skus dropped
--   support(A,B)      = baskets with A and B / baskets                  (per period x store cluster)
--   confidence(A->B)  = baskets with A and B / baskets with A
--   lift(A->B)        = confidence(A->B) / (baskets with B / baskets)
--   conviction(A->B)  = (1 - support(B)) / (1 - confidence(A->B)), NULL when confidence = 1
--   only pairs seen in min_pair_txn_count baskets are kept, then the top max_consequents consequents per
--   antecedent by lift.
--
-- Skew handling: a few skus (bananas, milk, bags) appear in 20-30 % of all baskets, so their pairs land on
-- a handful of reducers. Pairs touching a "hot" sku (top hot_sku_pct by basket count) are aggregated in two
-- phases with a salt of salt_buckets values, everything else in one phase. hive.groupby.skewindata does the
-- same for every key and doubles the shuffle - measured 31 h vs 24 h on FY2022 (RDE-1560).
--
-- UDFs (synth-hive-udfs, jar from hive.udf_jar in config/base.yaml, owned by the platform team):
--   fiscal_period_of(date)    com.synthmart.hive.udf.FiscalPeriodUDF     4-5-4 period id, e.g. FY2023P12.
--                             Joining 20B lines to dim_date was the most expensive stage before RDE-1302.
--   basket_pairs(array)       com.synthmart.hive.udf.BasketPairsUDTF     emits (sku_a, sku_b) with sku_a < sku_b
--                             for a sorted distinct array, n*(n-1)/2 rows, no self-join needed
--   approx_distinct(value)    com.synthmart.hive.udf.HllDistinctCountUDAF HyperLogLog distinct count for the
--                             volume report (exact COUNT DISTINCT over 4B baskets costs 40 minutes)
--
-- Scratch tables: synth_features.tmp_ba_* (dropped up front and at the end, not part of the catalogue).
--
-- Parameters (hivevar):
--   start_dt : first day of the first fiscal period to rebuild, YYYY-MM-DD
--   end_dt   : last day of the last fiscal period to rebuild, YYYY-MM-DD
--   udf_jar  : HDFS path of synth-hive-udfs, e.g. hdfs://nameservice1/apps/synthmart/lib/synth-hive-udfs-1.8.2.jar
-- Model constants (SET hivevar below - change together with BasketAffinityJob and business.basket_*):
--   basket_min_size 2, basket_max_size 40, min_pair_txn_count 25, max_consequents 200,
--   hot_sku_pct 0.002, salt_buckets 32
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar start_dt=2023-10-01 --hivevar end_dt=2023-12-30 \
--           --hivevar udf_jar=hdfs://nameservice1/apps/synthmart/lib/synth-hive-udfs-1.8.2.jar \
--           -f sql/marts/heavy_basket_affinity_history.hql
--
-- Change history:
--   2020-04-28  RDE-720   MO   initial version: self-join of lines on txn_id, chain level, MR (70 h / year)
--   2020-11-17  RDE-1001  MO   BasketPairsUDTF from the platform jar replaces the self-join
--   2021-06-29  RDE-1302  KM   FiscalPeriodUDF instead of the dim_date join, Hive-on-Spark
--   2022-01-11  RDE-1560  KM   two-phase salted aggregation for hot skus, skewindata off
--   2022-07-26  RDE-1710  MO   per store cluster with nearest-period cluster assignment, cluster -1
--   2023-03-07  RDE-1880  HW   pharmacy excluded (PRIV-118), pair volume guard before generation
--   2023-12-12  RDE-2240  HW   jar 1.8.2 (HllDistinctCountUDAF), chunk summary for the resume file
-- =====================================================================================================

ADD JAR ${hivevar:udf_jar};
CREATE TEMPORARY FUNCTION fiscal_period_of AS 'com.synthmart.hive.udf.FiscalPeriodUDF';
CREATE TEMPORARY FUNCTION basket_pairs AS 'com.synthmart.hive.udf.BasketPairsUDTF';
CREATE TEMPORARY FUNCTION approx_distinct AS 'com.synthmart.hive.udf.HllDistinctCountUDAF';

SET hivevar:basket_min_size=2;
SET hivevar:basket_max_size=40;
SET hivevar:min_pair_txn_count=25;
SET hivevar:max_consequents=200;
SET hivevar:hot_sku_pct=0.002;
SET hivevar:salt_buckets=32;

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.heavy;
SET mapreduce.job.queuename=root.synthmart.heavy;
SET spark.executor.memory=24g;
SET spark.executor.memoryOverhead=6144;
SET spark.executor.cores=5;
SET spark.dynamicAllocation.enabled=true;
SET spark.dynamicAllocation.maxExecutors=130;
SET spark.shuffle.service.enabled=true;
SET spark.network.timeout=800s;
SET spark.shuffle.io.maxRetries=10;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=200;
SET hive.exec.max.dynamic.partitions.pernode=100;
-- no-op on Hive 2.x (bucketing is always enforced) - kept for the CDH 5 DR cluster which still runs Hive 1.1
SET hive.enforce.bucketing=true;
SET hive.optimize.sort.dynamic.partition=true;
SET hive.exec.compress.output=true;
SET hive.exec.compress.intermediate=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask=true;
SET hive.auto.convert.join.noconditionaltask.size=1073741824;
SET hive.groupby.skewindata=false;
SET hive.map.aggr=true;
SET hive.map.aggr.hash.percentmemory=0.3;
SET hive.exec.reducers.bytes.per.reducer=1073741824;
SET hive.exec.reducers.max=4000;
SET hive.strict.checks.cartesian.product=false;
SET hive.vectorized.execution.enabled=true;


-- -----------------------------------------------------------------------------------------------------
-- 0. Scratch tables left behind by a failed run of the same chunk.
-- -----------------------------------------------------------------------------------------------------
DROP TABLE IF EXISTS synth_features.tmp_ba_periods PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_store_cluster PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_products PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_baskets PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_item_counts PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_totals PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_hot_skus PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_pair_partials PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_pair_counts PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_metrics PURGE;


-- -----------------------------------------------------------------------------------------------------
-- 1. Fiscal periods of the chunk. A chunk must cover whole periods - a partial period would overwrite the
--    period_id partition with a fraction of its baskets. The assert stops the run when start_dt / end_dt
--    are not period boundaries (run_heavy_backfill.py derives them from date_utils.fiscal_periods_between).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_periods STORED AS PARQUET AS
SELECT
    d.fiscal_period_id                                               AS period_id,
    min(d.fiscal_period_start_date)                                  AS period_start_date,
    max(d.fiscal_period_end_date)                                    AS period_end_date,
    count(*)                                                         AS days_in_chunk
FROM synth_core.dim_date d
WHERE d.calendar_date >= CAST('${hivevar:start_dt}' AS DATE)
  AND d.calendar_date <= CAST('${hivevar:end_dt}' AS DATE)
GROUP BY d.fiscal_period_id;

SELECT
    assert_true(min(p.period_start_date) = CAST('${hivevar:start_dt}' AS DATE)) AS starts_on_period_boundary,
    assert_true(max(p.period_end_date) = CAST('${hivevar:end_dt}' AS DATE))     AS ends_on_period_boundary,
    assert_true(sum(CASE WHEN datediff(p.period_end_date, p.period_start_date) + 1 <> p.days_in_chunk
                         THEN 1 ELSE 0 END) = 0)                     AS whole_periods_only,
    count(*)                                                         AS periods_in_chunk
FROM synth_features.tmp_ba_periods p;


-- -----------------------------------------------------------------------------------------------------
-- 2. Store -> cluster per period. Clusters are assigned at period end by store_performance_features;
--    a period without assignment (before FY2020, or the period being closed) uses the nearest assignment
--    of the store, the last one before first. Stores never clustered (new stores, S0900) get -1.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_store_cluster STORED AS PARQUET AS
SELECT
    x.store_id,
    x.period_id,
    coalesce(x.cluster_before, x.cluster_after, -1)                  AS store_cluster_id
FROM (
    SELECT
        sp.store_id,
        sp.period_id,
        last_value(f.store_cluster_id, true) OVER (
            PARTITION BY sp.store_id ORDER BY sp.period_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)        AS cluster_before,
        first_value(f.store_cluster_id, true) OVER (
            PARTITION BY sp.store_id ORDER BY sp.period_id
            ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)        AS cluster_after
    FROM (
        SELECT s.store_id, p.period_id
        FROM synth_core.dim_store s
        CROSS JOIN synth_features.tmp_ba_periods p
    ) sp
    LEFT OUTER JOIN synth_features.store_performance_features f
      ON (f.store_id = sp.store_id AND f.fiscal_period_id = sp.period_id)
) x;


-- -----------------------------------------------------------------------------------------------------
-- 3. Products eligible for affinity: current catalogue minus pharmacy (D80, privacy review PRIV-118).
--    ~245k rows, map-joined into the 20B-line scan.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_products STORED AS PARQUET AS
SELECT
    p.sku_id,
    p.category_cd,
    p.dept_cd
FROM synth_core.v_product_current p
WHERE p.dept_cd <> 'D80';


-- -----------------------------------------------------------------------------------------------------
-- 4. Baskets: one row per sale transaction with the sorted distinct sku array.
--    * all channels: web/app orders are baskets too (store S0900 fulfils them, cluster -1)
--    * return lines and non-positive quantities are not purchases
--    * baskets above basket_max_size skus are B2B / bulk buyers (caterers, schools) and would add
--      ~780 pairs each, below basket_min_size there is no pair
--    Output ~4.3B rows for 3 years, written as parquet with the item array (avg 4.6 skus).
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_baskets STORED AS PARQUET AS
SELECT /*+ MAPJOIN(sc) */
    b.period_id,
    coalesce(sc.store_cluster_id, -1)                                AS store_cluster_id,
    b.txn_id,
    b.channel,
    b.items,
    b.basket_size
FROM (
    SELECT /*+ MAPJOIN(pr) */
        fiscal_period_of(f.sale_dt)                                  AS period_id,
        f.txn_id,
        f.store_id,
        f.channel,
        sort_array(collect_set(f.sku_id))                            AS items,
        size(collect_set(f.sku_id))                                  AS basket_size
    FROM synth_core.fact_sales_line f
    JOIN synth_features.tmp_ba_products pr
      ON (f.sku_id = pr.sku_id)
    WHERE f.sale_dt >= '${hivevar:start_dt}'
      AND f.sale_dt <= '${hivevar:end_dt}'
      AND NOT f.is_return
      AND f.qty > 0
    GROUP BY fiscal_period_of(f.sale_dt), f.txn_id, f.store_id, f.channel
) b
LEFT OUTER JOIN synth_features.tmp_ba_store_cluster sc
  ON (sc.store_id = b.store_id AND sc.period_id = b.period_id)
WHERE b.basket_size >= ${hivevar:basket_min_size}
  AND b.basket_size <= ${hivevar:basket_max_size};


-- -----------------------------------------------------------------------------------------------------
-- 5. Item support counts and basket totals per period x cluster. Totals count every basket that passed
--    the size filter, so support values are comparable with the Spark job.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_totals STORED AS PARQUET AS
SELECT
    bk.period_id,
    bk.store_cluster_id,
    count(*)                                                         AS total_txn_count,
    sum(CAST(bk.basket_size AS BIGINT) * (bk.basket_size - 1) / 2)   AS candidate_pair_rows,
    avg(bk.basket_size)                                              AS avg_basket_size
FROM synth_features.tmp_ba_baskets bk
GROUP BY bk.period_id, bk.store_cluster_id;

CREATE TABLE synth_features.tmp_ba_item_counts STORED AS PARQUET AS
SELECT
    bk.period_id,
    bk.store_cluster_id,
    it.sku_id,
    count(*)                                                         AS txn_count
FROM synth_features.tmp_ba_baskets bk
LATERAL VIEW explode(bk.items) it AS sku_id
GROUP BY bk.period_id, bk.store_cluster_id, it.sku_id;


-- -----------------------------------------------------------------------------------------------------
-- Pair volume guard. BasketPairsUDTF emits n*(n-1)/2 rows per basket - a broken basket_max_size or a
-- duplicated fact partition shows up here as a jump far above the ~4B candidate rows per period, and the
-- chunk is stopped before it fills the shuffle disks of the whole cluster (incident INC-4471, 2022-11).
-- -----------------------------------------------------------------------------------------------------
SELECT
    t.period_id,
    sum(t.total_txn_count)                                           AS baskets,
    sum(t.candidate_pair_rows)                                       AS candidate_pair_rows,
    round(sum(t.avg_basket_size * t.total_txn_count) / sum(t.total_txn_count), 2) AS avg_basket_size,
    assert_true(sum(t.candidate_pair_rows) < 12000000000)            AS pair_volume_ok
FROM synth_features.tmp_ba_totals t
GROUP BY t.period_id
ORDER BY t.period_id;


-- -----------------------------------------------------------------------------------------------------
-- 6. Hot skus per period x cluster: the top hot_sku_pct by basket count (PERCENT_RANK over the cluster's
--    item counts) plus anything present in more than 5 % of the cluster's baskets. Typically 400-600 skus
--    per period and cluster, small enough to map-join into the pair stage.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_hot_skus STORED AS PARQUET AS
SELECT
    r.period_id,
    r.store_cluster_id,
    r.sku_id,
    r.txn_count,
    r.share_of_baskets
FROM (
    SELECT
        ic.period_id,
        ic.store_cluster_id,
        ic.sku_id,
        ic.txn_count,
        ic.txn_count / t.total_txn_count                             AS share_of_baskets,
        PERCENT_RANK() OVER (PARTITION BY ic.period_id, ic.store_cluster_id ORDER BY ic.txn_count)
                                                                     AS volume_pct_rank
    FROM synth_features.tmp_ba_item_counts ic
    JOIN synth_features.tmp_ba_totals t
      ON (t.period_id = ic.period_id AND t.store_cluster_id = ic.store_cluster_id)
) r
WHERE r.volume_pct_rank >= 1 - ${hivevar:hot_sku_pct}
   OR r.share_of_baskets > 0.05;


-- -----------------------------------------------------------------------------------------------------
-- 7. Pair generation, phase 1 (salted partial counts). Pairs with a hot sku on either side get a salt
--    from the transaction id, so one (milk, bananas) key becomes salt_buckets keys on different reducers.
--    Cold pairs keep salt 0 and are effectively final after this stage.
--    ~50B pair rows produced by the UDTF for 3 years, ~6B partial rows written.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_pair_partials STORED AS PARQUET AS
SELECT /*+ MAPJOIN(ha, hb) */
    pp.period_id,
    pp.store_cluster_id,
    pp.sku_a,
    pp.sku_b,
    CASE WHEN ha.sku_id IS NOT NULL OR hb.sku_id IS NOT NULL
         THEN pmod(hash(pp.txn_id), ${hivevar:salt_buckets})
         ELSE 0
    END                                                              AS salt,
    count(*)                                                         AS partial_txn_count
FROM (
    SELECT bk.period_id, bk.store_cluster_id, bk.txn_id, pr.sku_a, pr.sku_b
    FROM synth_features.tmp_ba_baskets bk
    LATERAL VIEW basket_pairs(bk.items) pr AS sku_a, sku_b
) pp
LEFT OUTER JOIN synth_features.tmp_ba_hot_skus ha
  ON (ha.period_id = pp.period_id AND ha.store_cluster_id = pp.store_cluster_id AND ha.sku_id = pp.sku_a)
LEFT OUTER JOIN synth_features.tmp_ba_hot_skus hb
  ON (hb.period_id = pp.period_id AND hb.store_cluster_id = pp.store_cluster_id AND hb.sku_id = pp.sku_b)
GROUP BY
    pp.period_id,
    pp.store_cluster_id,
    pp.sku_a,
    pp.sku_b,
    CASE WHEN ha.sku_id IS NOT NULL OR hb.sku_id IS NOT NULL
         THEN pmod(hash(pp.txn_id), ${hivevar:salt_buckets})
         ELSE 0
    END;


-- -----------------------------------------------------------------------------------------------------
-- 8. Phase 2: remove the salt and apply the support threshold. ~1.9B unordered pairs survive for 3 years.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_pair_counts STORED AS PARQUET AS
SELECT
    pt.period_id,
    pt.store_cluster_id,
    pt.sku_a,
    pt.sku_b,
    sum(pt.partial_txn_count)                                        AS pair_txn_count
FROM synth_features.tmp_ba_pair_partials pt
GROUP BY pt.period_id, pt.store_cluster_id, pt.sku_a, pt.sku_b
HAVING sum(pt.partial_txn_count) >= ${hivevar:min_pair_txn_count};

-- partials are the largest scratch table (~1.4 TB for 3 years), free the space before the metric stage
DROP TABLE IF EXISTS synth_features.tmp_ba_pair_partials PURGE;


-- -----------------------------------------------------------------------------------------------------
-- 9. Metrics in both directions. Each unordered pair (a < b) is exploded into a->b and b->a with an
--    array of two structs, so the pair counts are read once. Item counts and categories are joined for
--    both skus; totals are per period x cluster.
-- -----------------------------------------------------------------------------------------------------
CREATE TABLE synth_features.tmp_ba_metrics STORED AS PARQUET AS
WITH directed AS (
    SELECT
        pc.period_id,
        pc.store_cluster_id,
        dr.antecedent_sku,
        dr.consequent_sku,
        pc.pair_txn_count
    FROM synth_features.tmp_ba_pair_counts pc
    LATERAL VIEW explode(array(
        named_struct('antecedent_sku', pc.sku_a, 'consequent_sku', pc.sku_b),
        named_struct('antecedent_sku', pc.sku_b, 'consequent_sku', pc.sku_a)
    )) d AS dr
),

counted AS (
    SELECT /*+ MAPJOIN(t, pa, pb) */
        di.period_id,
        di.store_cluster_id,
        di.antecedent_sku,
        di.consequent_sku,
        pa.category_cd                                               AS antecedent_category_cd,
        pb.category_cd                                               AS consequent_category_cd,
        di.pair_txn_count,
        ia.txn_count                                                 AS antecedent_txn_count,
        ib.txn_count                                                 AS consequent_txn_count,
        t.total_txn_count
    FROM directed di
    JOIN synth_features.tmp_ba_item_counts ia
      ON (ia.period_id = di.period_id AND ia.store_cluster_id = di.store_cluster_id
          AND ia.sku_id = di.antecedent_sku)
    JOIN synth_features.tmp_ba_item_counts ib
      ON (ib.period_id = di.period_id AND ib.store_cluster_id = di.store_cluster_id
          AND ib.sku_id = di.consequent_sku)
    JOIN synth_features.tmp_ba_totals t
      ON (t.period_id = di.period_id AND t.store_cluster_id = di.store_cluster_id)
    JOIN synth_features.tmp_ba_products pa
      ON (pa.sku_id = di.antecedent_sku)
    JOIN synth_features.tmp_ba_products pb
      ON (pb.sku_id = di.consequent_sku)
)

SELECT
    c.period_id,
    c.store_cluster_id,
    c.antecedent_sku,
    c.consequent_sku,
    c.antecedent_category_cd,
    c.consequent_category_cd,
    c.pair_txn_count,
    c.antecedent_txn_count,
    c.consequent_txn_count,
    c.total_txn_count,
    CAST(c.pair_txn_count AS DOUBLE) / c.total_txn_count             AS support,
    CAST(c.pair_txn_count AS DOUBLE) / c.antecedent_txn_count        AS confidence,
    (CAST(c.pair_txn_count AS DOUBLE) / c.antecedent_txn_count)
        / (CAST(c.consequent_txn_count AS DOUBLE) / c.total_txn_count) AS lift,
    CASE
        WHEN c.pair_txn_count >= c.antecedent_txn_count THEN CAST(NULL AS DOUBLE)
        ELSE (1 - CAST(c.consequent_txn_count AS DOUBLE) / c.total_txn_count)
             / (1 - CAST(c.pair_txn_count AS DOUBLE) / c.antecedent_txn_count)
    END                                                              AS conviction
FROM counted c;


-- -----------------------------------------------------------------------------------------------------
-- 10. Prune and publish. Keep pairs with lift >= 1 (positive association) and the top max_consequents
--     consequents per antecedent, then rewrite each period partition of the bucketed table
--     (CLUSTERED BY antecedent_sku INTO 256 BUCKETS - Hive routes rows to bucket files itself).
-- -----------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_features.basket_affinity_pairs PARTITION (period_id)
SELECT
    k.antecedent_sku,
    k.consequent_sku,
    k.antecedent_category_cd,
    k.consequent_category_cd,
    k.store_cluster_id,
    k.pair_txn_count,
    k.antecedent_txn_count,
    k.consequent_txn_count,
    k.total_txn_count,
    k.support,
    k.confidence,
    k.lift,
    k.conviction,
    current_timestamp()                                              AS load_ts,
    k.period_id
FROM (
    SELECT
        m.*,
        ROW_NUMBER() OVER (
            PARTITION BY m.period_id, m.store_cluster_id, m.antecedent_sku
            ORDER BY m.lift DESC, m.confidence DESC, m.consequent_sku
        )                                                            AS consequent_rank
    FROM synth_features.tmp_ba_metrics m
    WHERE m.lift >= 1.0
) k
WHERE k.consequent_rank <= ${hivevar:max_consequents};

ANALYZE TABLE synth_features.basket_affinity_pairs PARTITION (period_id) COMPUTE STATISTICS;


-- -----------------------------------------------------------------------------------------------------
-- 11. Chunk summary for run_heavy_backfill.py (parsed into the resume state JSON) and the runbook.
-- -----------------------------------------------------------------------------------------------------
SELECT
    bp.period_id,
    count(*)                                                         AS pair_rows,
    approx_distinct(bp.antecedent_sku)                               AS antecedent_skus_est,
    count(DISTINCT bp.store_cluster_id)                              AS clusters,
    round(percentile_approx(bp.lift, 0.5), 3)                        AS median_lift,
    round(percentile_approx(bp.lift, 0.99), 3)                       AS p99_lift,
    max(bp.total_txn_count)                                          AS max_cluster_baskets
FROM synth_features.basket_affinity_pairs bp
JOIN synth_features.tmp_ba_periods p
  ON (bp.period_id = p.period_id)
GROUP BY bp.period_id
ORDER BY bp.period_id;


-- -----------------------------------------------------------------------------------------------------
-- 12. Stability of the strongest associations across consecutive periods of the chunk. Merchandising
--     only trusts a pair that survives from one period to the next; a retention far below the usual
--     55-65 % means a catalogue re-mapping split skus between periods.
-- -----------------------------------------------------------------------------------------------------
WITH top_pairs AS (
    SELECT tp.period_id, tp.store_cluster_id, tp.antecedent_sku, tp.consequent_sku
    FROM (
        SELECT
            m.period_id, m.store_cluster_id, m.antecedent_sku, m.consequent_sku,
            NTILE(100) OVER (PARTITION BY m.period_id, m.store_cluster_id ORDER BY m.lift DESC) AS lift_percentile
        FROM synth_features.tmp_ba_metrics m
        WHERE m.pair_txn_count >= 4 * ${hivevar:min_pair_txn_count}
    ) tp
    WHERE tp.lift_percentile <= 5
),

sequenced AS (
    SELECT
        t.*,
        LAG(t.period_id) OVER (
            PARTITION BY t.store_cluster_id, t.antecedent_sku, t.consequent_sku ORDER BY t.period_id) AS prev_period_id,
        LEAD(t.period_id) OVER (
            PARTITION BY t.store_cluster_id, t.antecedent_sku, t.consequent_sku ORDER BY t.period_id) AS next_period_id
    FROM top_pairs t
),

period_order AS (
    SELECT
        p.period_id,
        LAG(p.period_id) OVER (ORDER BY p.period_start_date)         AS previous_period_id
    FROM synth_features.tmp_ba_periods p
)

SELECT
    s.period_id,
    count(*)                                                         AS top_pairs,
    sum(CASE WHEN s.prev_period_id = po.previous_period_id THEN 1 ELSE 0 END) AS carried_from_previous,
    round(sum(CASE WHEN s.prev_period_id = po.previous_period_id THEN 1 ELSE 0 END) / count(*) * 100, 1)
                                                                     AS retention_pct,
    sum(CASE WHEN s.next_period_id IS NULL THEN 1 ELSE 0 END)        AS not_in_next_period
FROM sequenced s
JOIN period_order po
  ON (s.period_id = po.period_id)
WHERE po.previous_period_id IS NOT NULL
GROUP BY s.period_id
ORDER BY s.period_id;


-- -----------------------------------------------------------------------------------------------------
-- 13. Category x category view for the merchandising review deck (chain level, latest period of the
--     chunk): weighted lift of the department pairs that drive cross-merchandising decisions.
-- -----------------------------------------------------------------------------------------------------
SELECT
    m.antecedent_category_cd,
    m.consequent_category_cd,
    count(*)                                                         AS sku_pairs,
    sum(m.pair_txn_count)                                            AS pair_baskets,
    round(sum(m.lift * m.pair_txn_count) / sum(m.pair_txn_count), 3) AS weighted_lift,
    round(avg(m.confidence), 4)                                      AS avg_confidence
FROM synth_features.tmp_ba_metrics m
JOIN (
    SELECT p.period_id, ROW_NUMBER() OVER (ORDER BY p.period_start_date DESC) AS recency
    FROM synth_features.tmp_ba_periods p
) lp
  ON (m.period_id = lp.period_id AND lp.recency = 1)
WHERE m.antecedent_category_cd <> m.consequent_category_cd
GROUP BY m.antecedent_category_cd, m.consequent_category_cd
HAVING sum(m.pair_txn_count) >= 1000
ORDER BY weighted_lift DESC
LIMIT 200;


DROP TABLE IF EXISTS synth_features.tmp_ba_metrics PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_pair_counts PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_pair_partials PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_hot_skus PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_item_counts PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_totals PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_baskets PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_products PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_store_cluster PURGE;
DROP TABLE IF EXISTS synth_features.tmp_ba_periods PURGE;
