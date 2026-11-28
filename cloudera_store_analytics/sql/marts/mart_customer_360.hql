-- =====================================================================================================
-- mart_customer_360.hql                                                    ** LEGACY HIVE BACKFILL PATH **
--
-- Builds one snapshot of synth_mart.customer_360 in Hive: profile + RFM + behaviour + LTV + churn and
-- propensity scores + segment + next best action, one row per current customer.
--
-- The daily writer is analytics/customer_360_builder.py (Customer360BuildJob). This file is kept for
-- backfills of old snapshots after a scoring re-run (Spark needs the heavy queue for that, Hive-on-Spark
-- fits in root.synthmart.etl overnight) and for the DR runbook. derive_customer_segment and NBA_RULES in the
-- Spark job are the reference; the CASE blocks below were aligned with them in RDE-2102 and drift has
-- happened before - diff both when changing either (known gap: the Spark job also suppresses actions for
-- customers contacted in the last 7 days, which needs the campaign history this file cannot see).
--
-- Sources : synth_core.v_customer_current          profile (SCD2 current, not deleted)
--           synth_features.v_customer_features_latest  RFM, behaviour and LTV features
--           synth_mart.customer_model_scores        churn (champion), propensity / propensity_legacy
--           synth_core.dim_store                    region fallback through the preferred store
-- Target  : synth_mart.customer_360, partition snapshot_dt (static)
-- Volume  : ~40M customers, 25-35 minutes with the bucket map join on loyalty_id
--
-- Parameters (hivevar):
--   snapshot_dt : snapshot date to build, YYYY-MM-DD. Scores are read from score_dt = snapshot_dt.
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar snapshot_dt=2024-01-15 -f sql/marts/mart_customer_360.hql
--
-- Churn bands mirror business_rules.churn_risk_band defaults (LOW 0.0 / MEDIUM 0.35 / HIGH 0.6 /
-- CRITICAL 0.8) and are only used when the scoring job did not set score_band.
--
-- Change history:
--   2020-05-19  RDE-760   DL   initial version (profile + RFM)
--   2020-12-08  RDE-1012  DL   churn and propensity scores, next best action
--   2021-09-21  RDE-1352  KM   Spark builder becomes primary, this file kept for backfills
--   2022-07-05  RDE-1688  AS   propensity_legacy fallback when the propensity family is missing for a day
--   2023-09-12  RDE-2102  HW   segment / NBA rules re-aligned with Customer360BuildJob
-- =====================================================================================================

SET hive.execution.engine=spark;
SET spark.yarn.queue=root.synthmart.etl;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
-- dim_customer is bucketed and sorted on loyalty_id (64 buckets)
SET hive.optimize.bucketmapjoin=true;
SET hive.optimize.bucketmapjoin.sortedmerge=true;
SET hive.auto.convert.sortmerge.join=true;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask.size=268435456;
SET hive.exec.parallel=true;
SET hive.vectorized.execution.enabled=true;
SET spark.executor.memory=14g;
SET spark.executor.memoryOverhead=2048;
SET spark.executor.cores=4;
SET spark.dynamicAllocation.maxExecutors=48;


WITH profile AS (
    SELECT
        c.customer_sk,
        c.loyalty_id,
        c.customer_ref,
        c.age_band,
        c.gender_cd,
        c.address.region_cd                                          AS address_region_cd,
        c.preferred_store_id,
        c.loyalty_tier,
        c.enrollment_date,
        c.marketing_opt_in,
        c.contact_channels
    FROM synth_core.v_customer_current c
    WHERE c.loyalty_id IS NOT NULL
),

features AS (
    SELECT
        f.customer_sk,
        f.rfm_segment,
        f.r_score,
        f.f_score,
        f.m_score,
        f.monetary_365d,
        f.frequency_365d,
        f.recency_days,
        f.tenure_days,
        f.preferred_channel,
        f.top_category_cd,
        f.promo_purchase_ratio,
        f.return_rate_365d,
        f.web_conversion_rate_90d,
        f.cart_abandon_rate_30d,
        f.web_sessions_30d,
        f.points_balance,
        f.predicted_ltv_36m,
        f.ltv_decile
    FROM synth_features.v_customer_features_latest f
),

churn AS (
    SELECT s.customer_sk, s.score AS churn_score, s.score_band
    FROM (
        SELECT
            m.customer_sk, m.score, m.score_band,
            ROW_NUMBER() OVER (PARTITION BY m.customer_sk ORDER BY m.scored_ts DESC) AS rn
        FROM synth_mart.customer_model_scores m
        WHERE m.score_dt = '${hivevar:snapshot_dt}'
          AND m.model_family = 'churn'
          AND m.is_champion = true
    ) s
    WHERE s.rn = 1
),

propensity_exploded AS (
    -- score_details holds one probability per department; the legacy MLlib family is used only when the
    -- current family did not score the customer that day
    SELECT
        m.customer_sk,
        m.model_family,
        d.dept_name,
        d.probability,
        CASE m.model_family WHEN 'propensity' THEN 1 ELSE 2 END      AS family_priority
    FROM synth_mart.customer_model_scores m
    LATERAL VIEW explode(m.score_details) d AS dept_name, probability
    WHERE m.score_dt = '${hivevar:snapshot_dt}'
      AND m.model_family IN ('propensity', 'propensity_legacy')
      AND m.is_champion = true
),

propensity_top AS (
    SELECT t.customer_sk, t.dept_name AS propensity_top_category, t.probability AS propensity_top_score
    FROM (
        SELECT
            e.customer_sk, e.dept_name, e.probability,
            ROW_NUMBER() OVER (PARTITION BY e.customer_sk
                               ORDER BY e.family_priority, e.probability DESC, e.dept_name) AS rn
        FROM propensity_exploded e
    ) t
    WHERE t.rn = 1
),

store_region AS (
    SELECT s.store_id, s.region_cd FROM synth_core.dim_store s
),

joined AS (
    SELECT /*+ MAPJOIN(sr) */
        p.customer_sk,
        p.loyalty_id,
        p.customer_ref,
        p.age_band,
        p.gender_cd,
        coalesce(p.address_region_cd, sr.region_cd, 'UNK')           AS region_cd,
        p.preferred_store_id,
        p.loyalty_tier,
        p.enrollment_date,
        coalesce(f.tenure_days, datediff('${hivevar:snapshot_dt}', p.enrollment_date)) AS tenure_days,
        coalesce(f.rfm_segment, 'NEW')                               AS rfm_segment,
        f.r_score,
        f.f_score,
        f.m_score,
        f.monetary_365d,
        f.frequency_365d,
        f.recency_days,
        f.preferred_channel,
        f.top_category_cd,
        f.promo_purchase_ratio,
        f.return_rate_365d,
        f.web_conversion_rate_90d,
        f.cart_abandon_rate_30d,
        f.web_sessions_30d,
        f.points_balance,
        f.predicted_ltv_36m,
        f.ltv_decile,
        ch.churn_score,
        coalesce(ch.score_band,
                 CASE
                     WHEN ch.churn_score IS NULL  THEN NULL
                     WHEN ch.churn_score >= 0.8   THEN 'CRITICAL'
                     WHEN ch.churn_score >= 0.6   THEN 'HIGH'
                     WHEN ch.churn_score >= 0.35  THEN 'MEDIUM'
                     ELSE 'LOW'
                 END)                                                AS churn_risk_band,
        pt.propensity_top_category,
        pt.propensity_top_score,
        coalesce(p.marketing_opt_in, false)                          AS marketing_opt_in,
        array_contains(p.contact_channels, 'APP')                    AS has_app
    FROM profile p
    LEFT OUTER JOIN features f
      ON (p.customer_sk = f.customer_sk)
    LEFT OUTER JOIN churn ch
      ON (p.customer_sk = ch.customer_sk)
    LEFT OUTER JOIN propensity_top pt
      ON (p.customer_sk = pt.customer_sk)
    LEFT OUTER JOIN store_region sr
      ON (p.preferred_store_id = sr.store_id)
),

segmented AS (
    SELECT
        j.*,
        CASE
            WHEN j.rfm_segment IN ('CHAMPIONS', 'LOYAL') AND j.churn_risk_band IN ('HIGH', 'CRITICAL') THEN 'VIP_AT_RISK'
            WHEN j.rfm_segment IN ('CHAMPIONS', 'LOYAL') AND coalesce(j.ltv_decile, 0) >= 8            THEN 'VIP'
            WHEN j.rfm_segment IN ('CHAMPIONS', 'LOYAL')                                              THEN 'LOYAL_CORE'
            WHEN j.rfm_segment IN ('POTENTIAL_LOYALIST', 'PROMISING')                                 THEN 'GROWTH'
            WHEN j.rfm_segment = 'NEW' OR coalesce(j.tenure_days, 0) < 90                             THEN 'NEW'
            WHEN j.rfm_segment IN ('AT_RISK', 'NEED_ATTENTION')                                       THEN 'AT_RISK'
            WHEN j.rfm_segment IN ('HIBERNATING', 'LOST')                                             THEN 'LAPSED'
            ELSE 'MASS'
        END                                                          AS customer_segment
    FROM joined j
),

actioned AS (
    -- first matching rule wins, same order as NBA_RULES
    SELECT
        s.*,
        CASE
            WHEN NOT s.marketing_opt_in                                                   THEN 'NO_CONTACT'
            WHEN s.customer_segment = 'VIP_AT_RISK'                                       THEN 'RETENTION_CALL'
            WHEN s.churn_risk_band IN ('HIGH', 'CRITICAL') AND coalesce(s.ltv_decile, 0) >= 5 THEN 'RETENTION_OFFER'
            WHEN s.customer_segment = 'LAPSED'                                            THEN 'WINBACK_COUPON'
            WHEN coalesce(s.cart_abandon_rate_30d, 0) >= 0.6 AND coalesce(s.web_sessions_30d, 0) >= 3
                                                                                          THEN 'CART_RECOVERY'
            WHEN s.customer_segment = 'NEW'                                               THEN 'WELCOME_SERIES'
            WHEN s.loyalty_tier IN ('BASIC', 'SILVER') AND coalesce(s.points_balance, 0) >= 5000
                                                                                          THEN 'TIER_UPGRADE_NUDGE'
            WHEN s.propensity_top_score >= 0.5 AND s.propensity_top_category IS NOT NULL
                 AND s.propensity_top_category <> coalesce(s.top_category_cd, '')         THEN concat('CROSS_SELL_', upper(s.propensity_top_category))
            WHEN NOT s.has_app AND s.preferred_channel = 'WEB'                            THEN 'APP_ADOPTION'
            ELSE 'NONE'
        END                                                          AS next_best_action
    FROM segmented s
)

INSERT OVERWRITE TABLE synth_mart.customer_360 PARTITION (snapshot_dt = '${hivevar:snapshot_dt}')
SELECT
    a.customer_sk,
    a.loyalty_id,
    a.customer_ref,
    a.age_band,
    a.gender_cd,
    a.region_cd,
    a.preferred_store_id,
    a.loyalty_tier,
    a.enrollment_date,
    CAST(a.tenure_days AS INT)                                       AS tenure_days,
    a.rfm_segment,
    a.r_score,
    a.f_score,
    a.m_score,
    a.monetary_365d,
    a.frequency_365d,
    a.preferred_channel,
    a.top_category_cd,
    a.promo_purchase_ratio,
    a.return_rate_365d,
    a.web_conversion_rate_90d,
    a.cart_abandon_rate_30d,
    a.points_balance,
    a.predicted_ltv_36m,
    a.ltv_decile,
    a.churn_score,
    a.churn_risk_band,
    a.propensity_top_category,
    a.propensity_top_score,
    a.customer_segment,
    a.marketing_opt_in,
    a.next_best_action,
    current_timestamp()                                              AS load_ts
FROM actioned a
DISTRIBUTE BY pmod(hash(a.customer_sk), 64)
SORT BY a.customer_sk;


-- -----------------------------------------------------------------------------------------------------
-- Snapshot profile for the backfill log: segment x action counts and score coverage. Coverage below 95 %
-- usually means the scores of that day were not re-run before the backfill.
-- -----------------------------------------------------------------------------------------------------
SELECT
    c.customer_segment,
    c.next_best_action,
    count(*)                                                         AS customer_cnt,
    round(avg(c.churn_score), 4)                                     AS avg_churn_score,
    round(sum(CASE WHEN c.churn_score IS NOT NULL THEN 1 ELSE 0 END) / count(*) * 100, 2) AS churn_coverage_pct,
    round(sum(CASE WHEN c.propensity_top_score IS NOT NULL THEN 1 ELSE 0 END) / count(*) * 100, 2)
                                                                     AS propensity_coverage_pct,
    round(avg(c.predicted_ltv_36m), 2)                               AS avg_predicted_ltv_36m
FROM synth_mart.customer_360 c
WHERE c.snapshot_dt = '${hivevar:snapshot_dt}'
GROUP BY c.customer_segment, c.next_best_action
ORDER BY customer_cnt DESC;
