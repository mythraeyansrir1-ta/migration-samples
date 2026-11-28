-- =====================================================================================================
-- mart_market_basket_recommendations.hql
--
-- Turns the affinity pairs of one fiscal period (synth_features.basket_affinity_pairs) into ranked
-- "frequently bought together" lists per store cluster: synth_mart.market_basket_recommendations.
--
-- Run by analytics/market_basket_mart.py (MarketBasketMartJob) through SqlRunner after feat_basket_affinity,
-- then published to jdbc:reporting/ecom.product_recommendations by reporting/jdbc_report_publisher.py.
-- Must parse in Spark SQL 2.4 and Hive 2.1.
--
-- Sources : synth_features.basket_affinity_pairs (both directions, per store_cluster_id, partition period_id)
--           synth_core.v_product_current (names, category, department)
-- Target  : synth_mart.market_basket_recommendations, partition period_id (static)
--
-- Ranking rules (e-commerce merchandising, RDE-1460):
--   * candidate pairs need lift >= min_lift, confidence >= 0.02 and at least 30 baskets together
--   * both products must be current in the catalogue; pharmacy (D80) is never recommended nor used as a
--     trigger (privacy review PRIV-118)
--   * at most 3 recommendations per sku from the same consequent category, so a sku is not followed by
--     ten flavours of the same yoghurt
--   * cluster lists are filled up to top_n with the chain-wide list. The chain-wide list is re-aggregated
--     here from the cluster counts (support / confidence / lift recomputed) and is also published as
--     store_cluster_id -1, the list used for stores without a cluster (new stores, the online DC).
--   * rank order: lift, confidence, support, then sku for a deterministic tie-break
--
-- Parameters (hivevar):
--   period_id : fiscal period of the affinity pairs, e.g. FY2023P12
--   min_lift  : minimum lift for a recommendation (1.2 in production)
--   top_n     : recommendations kept per cluster x sku (10 in production)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar period_id=FY2023P12 --hivevar min_lift=1.2 --hivevar top_n=10 \
--           -f sql/marts/mart_market_basket_recommendations.hql
--
-- Change history:
--   2020-06-30  RDE-801   MO   initial version (lift only, chain level)
--   2021-04-20  RDE-1160  MO   per store cluster, category diversity cap
--   2021-12-14  RDE-1460  KM   pharmacy exclusion, chain-wide back-fill, cluster -1 for unclustered stores
--   2023-01-31  RDE-1862  PN   runs through SqlRunner from MarketBasketMartJob
-- =====================================================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
-- chain totals and the cluster list are single-row / 7-row cross joins
SET hive.strict.checks.cartesian.product=false;
SET mapreduce.job.queuename=root.synthmart.etl;


WITH products AS (
    SELECT p.sku_id, p.product_name, p.category_cd, p.dept_cd
    FROM synth_core.v_product_current p
    WHERE p.dept_cd <> 'D80'
),

cluster_pairs AS (
    SELECT
        b.store_cluster_id,
        b.antecedent_sku,
        b.consequent_sku,
        b.antecedent_category_cd,
        b.consequent_category_cd,
        b.pair_txn_count,
        b.antecedent_txn_count,
        b.consequent_txn_count,
        b.total_txn_count,
        b.support,
        b.confidence,
        b.lift
    FROM synth_features.basket_affinity_pairs b
    WHERE b.period_id = '${hivevar:period_id}'
      AND b.antecedent_sku <> b.consequent_sku
      -- -1 rows (unclustered baskets) only feed the chain-wide re-aggregation below
),

cluster_totals AS (
    -- one total per cluster; the pairs table repeats it on every row
    SELECT t.store_cluster_id, max(t.total_txn_count) AS total_txn_count
    FROM cluster_pairs t
    GROUP BY t.store_cluster_id
),

sku_cluster_counts AS (
    SELECT s.store_cluster_id, s.antecedent_sku AS sku_id, max(s.antecedent_txn_count) AS txn_count
    FROM cluster_pairs s
    GROUP BY s.store_cluster_id, s.antecedent_sku
),

chain_sku_counts AS (
    SELECT c.sku_id, sum(c.txn_count) AS txn_count
    FROM sku_cluster_counts c
    GROUP BY c.sku_id
),

chain_pairs AS (
    SELECT
        -1                                                           AS store_cluster_id,
        cp.antecedent_sku,
        cp.consequent_sku,
        max(cp.consequent_category_cd)                               AS consequent_category_cd,
        sum(cp.pair_txn_count)                                       AS pair_txn_count
    FROM cluster_pairs cp
    GROUP BY cp.antecedent_sku, cp.consequent_sku
),

chain_metrics AS (
    SELECT
        ch.store_cluster_id,
        ch.antecedent_sku,
        ch.consequent_sku,
        ch.consequent_category_cd,
        ch.pair_txn_count,
        CAST(ch.pair_txn_count AS DOUBLE) / tot.chain_total                         AS support,
        CAST(ch.pair_txn_count AS DOUBLE) / ca.txn_count                            AS confidence,
        (CAST(ch.pair_txn_count AS DOUBLE) / ca.txn_count) / (CAST(cc.txn_count AS DOUBLE) / tot.chain_total)
                                                                                    AS lift
    FROM chain_pairs ch
    JOIN chain_sku_counts ca
      ON (ch.antecedent_sku = ca.sku_id)
    JOIN chain_sku_counts cc
      ON (ch.consequent_sku = cc.sku_id)
    CROSS JOIN (SELECT sum(ct.total_txn_count) AS chain_total FROM cluster_totals ct) tot
),

candidates AS (
    SELECT p.store_cluster_id, p.antecedent_sku, p.consequent_sku, p.consequent_category_cd,
           p.pair_txn_count, p.support, p.confidence, p.lift, 1 AS source_priority
    FROM cluster_pairs p
    WHERE p.store_cluster_id >= 0
    UNION ALL
    SELECT m.store_cluster_id, m.antecedent_sku, m.consequent_sku, m.consequent_category_cd,
           m.pair_txn_count, m.support, m.confidence, m.lift, 1 AS source_priority
    FROM chain_metrics m
    UNION ALL
    -- chain-wide list offered to every real cluster as back-fill
    SELECT ck.store_cluster_id, m.antecedent_sku, m.consequent_sku, m.consequent_category_cd,
           m.pair_txn_count, m.support, m.confidence, m.lift, 2 AS source_priority
    FROM chain_metrics m
    CROSS JOIN (SELECT DISTINCT t.store_cluster_id FROM cluster_totals t WHERE t.store_cluster_id >= 0) ck
),

filtered AS (
    SELECT /*+ MAPJOIN(pa, pc) */
        c.store_cluster_id,
        c.antecedent_sku                                             AS sku_id,
        pa.product_name,
        pa.category_cd                                               AS antecedent_category_cd,
        c.consequent_sku                                             AS recommended_sku,
        pc.product_name                                              AS recommended_product_name,
        pc.category_cd                                               AS recommended_category_cd,
        c.pair_txn_count,
        c.support,
        c.confidence,
        c.lift,
        c.source_priority
    FROM candidates c
    JOIN products pa
      ON (c.antecedent_sku = pa.sku_id)
    JOIN products pc
      ON (c.consequent_sku = pc.sku_id)
    WHERE c.lift >= ${hivevar:min_lift}
      AND c.confidence >= 0.02
      AND c.pair_txn_count >= 30
),

deduplicated AS (
    -- a pair can come from the cluster itself and from the chain back-fill, keep the cluster one
    SELECT f.*
    FROM (
        SELECT
            x.*,
            ROW_NUMBER() OVER (PARTITION BY x.store_cluster_id, x.sku_id, x.recommended_sku
                               ORDER BY x.source_priority) AS pair_copy
        FROM filtered x
    ) f
    WHERE f.pair_copy = 1
),

diversified AS (
    SELECT d.*
    FROM (
        SELECT
            y.*,
            ROW_NUMBER() OVER (PARTITION BY y.store_cluster_id, y.sku_id, y.recommended_category_cd
                               ORDER BY y.source_priority, y.lift DESC, y.confidence DESC) AS category_rank
        FROM deduplicated y
    ) d
    WHERE d.category_rank <= 3
),

ranked AS (
    SELECT
        z.*,
        ROW_NUMBER() OVER (PARTITION BY z.store_cluster_id, z.sku_id
                           ORDER BY z.source_priority, z.lift DESC, z.confidence DESC, z.support DESC,
                                    z.recommended_sku) AS rec_rank
    FROM diversified z
)

INSERT OVERWRITE TABLE synth_mart.market_basket_recommendations PARTITION (period_id = '${hivevar:period_id}')
SELECT
    r.store_cluster_id,
    r.sku_id,
    r.product_name,
    r.recommended_sku,
    r.recommended_product_name,
    CAST(r.rec_rank AS INT)                                          AS rec_rank,
    r.lift,
    r.confidence,
    r.support,
    (r.antecedent_category_cd = r.recommended_category_cd)           AS same_category_flag,
    current_timestamp()                                              AS load_ts
FROM ranked r
WHERE r.rec_rank <= ${hivevar:top_n}
DISTRIBUTE BY r.store_cluster_id
SORT BY r.store_cluster_id, r.sku_id, r.rec_rank;


-- -----------------------------------------------------------------------------------------------------
-- Publication summary (MarketBasketMartJob logs it and refuses to publish when a cluster has less than
-- half of last period's skus with recommendations).
-- -----------------------------------------------------------------------------------------------------
SELECT
    m.store_cluster_id,
    count(DISTINCT m.sku_id)                                         AS skus_with_recs,
    count(*)                                                         AS rec_rows,
    round(avg(m.lift), 3)                                            AS avg_lift,
    round(sum(CASE WHEN m.same_category_flag THEN 1 ELSE 0 END) / count(*) * 100, 2) AS same_category_pct,
    sum(CASE WHEN m.rec_rank = ${hivevar:top_n} THEN 1 ELSE 0 END)   AS full_lists
FROM synth_mart.market_basket_recommendations m
WHERE m.period_id = '${hivevar:period_id}'
GROUP BY m.store_cluster_id
ORDER BY m.store_cluster_id;
