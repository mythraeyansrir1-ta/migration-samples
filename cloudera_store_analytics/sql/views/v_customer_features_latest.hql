-- =====================================================================================================================
-- sql/views/v_customer_features_latest.hql
--
-- Latest customer feature vector: the newest customer_rfm_daily snapshot joined to the newest
-- customer_behavior_features snapshot, plus the newest monthly customer_ltv_history row when the customer has one.
-- One row per customer_sk. This is the scoring input of the churn and propensity models.
--
--   rfm        latest snapshot_dt      inner join   (customers with a purchase in the last 365 days)
--   behaviour  latest snapshot_dt      inner join   on customer_sk
--   ltv        latest snapshot_month   left join    on customer_sk, NULL for customers newer than the last month run
--
-- Each table is taken at its own latest partition: behaviour normally lands minutes after RFM in the same daily
-- run, LTV is monthly. snapshot_dt is the RFM snapshot, ltv_snapshot_month tells how old the LTV columns are.
-- The LTV partition filter sits inside the derived table, in the outer WHERE it would turn the left join into an
-- inner join and drop all new customers.
--
-- Readers: scoring/feature_assembler.py, scoring/churn_scoring.py, analytics/customer_360_builder.py,
--          sql/marts/mart_customer_360.hql, monitoring/model_drift_monitor.py
--
-- Change history
--   2020-09-21  TNG  RDE-871   first version (RFM and behaviour)
--   2021-11-08  TNG  RDE-1462  web funnel and loyalty columns of the behaviour features exposed
--   2022-10-24  KMB  RDE-1915  customer_ltv_history columns and ltv_snapshot_month for churn model v4
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_features.v_customer_features_latest;

CREATE VIEW synth_features.v_customer_features_latest (
    customer_sk                 COMMENT 'Surrogate key of the current customer version',
    loyalty_id                  COMMENT 'SynthRewards member id',
    recency_days                COMMENT 'Days from the last purchase to snapshot_dt',
    frequency_90d               COMMENT 'Purchase transactions in 90 days',
    frequency_365d              COMMENT 'Purchase transactions in 365 days',
    monetary_90d                COMMENT 'Net sales in USD over 90 days',
    monetary_365d               COMMENT 'Net sales in USD over 365 days',
    avg_basket_value_365d       COMMENT 'Average basket value in USD over 365 days',
    r_score                     COMMENT 'Recency score 1 to 5',
    f_score                     COMMENT 'Frequency score 1 to 5',
    m_score                     COMMENT 'Monetary score 1 to 5',
    rfm_segment                 COMMENT 'RFM segment',
    first_purchase_dt           COMMENT 'Date of the first purchase',
    last_purchase_dt            COMMENT 'Date of the most recent purchase',
    tenure_days                 COMMENT 'Days since the first purchase',
    channel_mix                 COMMENT 'Share of net sales per channel',
    preferred_channel           COMMENT 'Channel with the highest share',
    category_share              COMMENT 'Share of net sales per category',
    top_category_cd             COMMENT 'Category with the highest share',
    distinct_categories_365d    COMMENT 'Distinct categories bought in 365 days',
    distinct_stores_365d        COMMENT 'Distinct stores shopped in 365 days',
    promo_purchase_ratio        COMMENT 'Share of purchased lines with a promotion',
    return_rate_365d            COMMENT 'Returned over purchased units in 365 days',
    avg_days_between_purchases  COMMENT 'Average gap in days between purchase dates',
    web_sessions_30d            COMMENT 'Non bot sessions in 30 days',
    web_product_views_30d       COMMENT 'Product views in 30 days',
    web_add_to_cart_30d         COMMENT 'Add to cart events in 30 days',
    web_purchases_30d           COMMENT 'Sessions with a purchase in 30 days',
    cart_abandon_rate_30d       COMMENT 'Cart abandonment rate in 30 days',
    web_conversion_rate_90d     COMMENT 'Session conversion rate in 90 days',
    days_since_last_web_visit   COMMENT 'Days since the last non bot session',
    points_balance              COMMENT 'Loyalty points balance',
    points_redeemed_365d        COMMENT 'Points redeemed in 365 days',
    tier_changes_365d           COMMENT 'Loyalty tier changes in 365 days',
    cohort_month                COMMENT 'Month of the first purchase (YYYY-MM), null without LTV row',
    months_active               COMMENT 'Months with a purchase since the first purchase',
    months_since_first_purchase COMMENT 'Months from cohort_month to the LTV snapshot month',
    cumulative_net_amt          COMMENT 'Lifetime net sales in USD',
    cumulative_margin_amt       COMMENT 'Lifetime gross margin in USD',
    trailing_12m_net_amt        COMMENT 'Net sales in USD over the trailing 12 months',
    trailing_12m_margin_amt     COMMENT 'Gross margin in USD over the trailing 12 months',
    trailing_12m_txn_cnt        COMMENT 'Purchase transactions over the trailing 12 months',
    predicted_ltv_36m           COMMENT 'Predicted customer value in USD over the next 36 months',
    ltv_decile                  COMMENT 'Decile of predicted_ltv_36m, 10 is the highest',
    churn_flag_next_90d         COMMENT 'Churn label of the LTV snapshot month, null while not observable',
    snapshot_dt                 COMMENT 'RFM snapshot date (YYYY-MM-DD) the row describes',
    ltv_snapshot_month          COMMENT 'Snapshot month (YYYY-MM) of the LTV columns, null without LTV row'
)
COMMENT 'Latest customer feature vector (RFM, behaviour and LTV), one row per customer'
AS
SELECT
    r.customer_sk,
    r.loyalty_id,
    r.recency_days,
    r.frequency_90d,
    r.frequency_365d,
    r.monetary_90d,
    r.monetary_365d,
    r.avg_basket_value_365d,
    r.r_score,
    r.f_score,
    r.m_score,
    r.rfm_segment,
    r.first_purchase_dt,
    r.last_purchase_dt,
    r.tenure_days,
    b.channel_mix,
    b.preferred_channel,
    b.category_share,
    b.top_category_cd,
    b.distinct_categories_365d,
    b.distinct_stores_365d,
    b.promo_purchase_ratio,
    b.return_rate_365d,
    b.avg_days_between_purchases,
    b.web_sessions_30d,
    b.web_product_views_30d,
    b.web_add_to_cart_30d,
    b.web_purchases_30d,
    b.cart_abandon_rate_30d,
    b.web_conversion_rate_90d,
    b.days_since_last_web_visit,
    b.points_balance,
    b.points_redeemed_365d,
    b.tier_changes_365d,
    l.cohort_month,
    l.months_active,
    l.months_since_first_purchase,
    l.cumulative_net_amt,
    l.cumulative_margin_amt,
    l.trailing_12m_net_amt,
    l.trailing_12m_margin_amt,
    l.trailing_12m_txn_cnt,
    l.predicted_ltv_36m,
    l.ltv_decile,
    l.churn_flag_next_90d,
    r.snapshot_dt,
    l.snapshot_month
FROM synth_features.customer_rfm_daily r
JOIN (
    SELECT MAX(snapshot_dt) AS max_snapshot_dt
    FROM synth_features.customer_rfm_daily
) rl
  ON r.snapshot_dt = rl.max_snapshot_dt
JOIN synth_features.customer_behavior_features b
  ON b.customer_sk = r.customer_sk
JOIN (
    SELECT MAX(snapshot_dt) AS max_snapshot_dt
    FROM synth_features.customer_behavior_features
) bl
  ON b.snapshot_dt = bl.max_snapshot_dt
LEFT JOIN (
    SELECT h.*
    FROM synth_features.customer_ltv_history h
    JOIN (
        SELECT MAX(snapshot_month) AS max_snapshot_month
        FROM synth_features.customer_ltv_history
    ) hl
      ON h.snapshot_month = hl.max_snapshot_month
) l
  ON l.customer_sk = r.customer_sk;
