-- =====================================================================================================================
-- sql/ddl/features/300_feature_tables.hql
--
-- Feature tables. External Parquet (snappy) under /data/synthmart/warehouse/features/<table>. Every feature job
-- also writes a metadata JSON per partition to /data/synthmart/warehouse/features/_metadata/<table>/ (row count,
-- null ratios, code version), see features/feature_base.py.
--
--   table                        partition          writer (features/)                         cadence
--   ---------------------------  -----------------  -----------------------------------------  -------------------
--   customer_rfm_daily           snapshot_dt        CustomerRfmJob (customer_rfm.py)           daily
--   customer_behavior_features   snapshot_dt        CustomerBehaviorFeaturesJob                daily
--   customer_ltv_history         snapshot_month     CustomerLtvHistoryJob (heavy rebuild)      monthly
--   product_demand_features      week_start_dt      ProductDemandFeaturesJob                   weekly (Sunday)
--   store_performance_features   fiscal_period_id   StorePerformanceFeaturesJob                fiscal period end
--   basket_affinity_pairs        period_id          BasketAffinityJob, heavy_basket_affinity_history.hql   period end
--   price_elasticity_features    as_of_week         PriceElasticityJob, heavy_price_elasticity_backfill.hql weekly
--
-- Monetary features are USD (net_amt_usd of the facts). Ratios are fractions between 0 and 1 unless the column
-- name ends in _pct, which holds percent values (12.5 = 12.5%).
-- The latest customer snapshot of the three customer tables is served through v_customer_features_latest.
--
-- Change history
--   2020-09-07  TNG  RDE-866   customer_rfm_daily and customer_behavior_features
--   2020-10-19  TNG  RDE-902   product_demand_features for the demand forecast
--   2021-01-25  DZE  RDE-1015  CDH 6.3: tables recreated as EXTERNAL under /data/synthmart/warehouse/features
--   2021-03-29  KMB  RDE-1110  store_performance_features
--   2021-09-27  TNG  RDE-1395  customer_rfm_daily bucketed by customer_sk (32) for the Hive scoring extract
--   2022-03-07  TNG  RDE-1622  basket_affinity_pairs and price_elasticity_features
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler (customer tables carry no direct PII)
--   2022-10-10  KMB  RDE-1902  customer_ltv_history (60 monthly snapshots)
--   2023-02-20  TNG  RDE-2051  basket_affinity_pairs 64 to 256 buckets, hot SKUs made single buckets too large
--   2023-06-12  KMB  RDE-2207  store_cluster_id and cluster_label in store_performance_features
-- =====================================================================================================================

USE synth_features;

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_rfm_daily
--   Grain    : one row per customer (current customer_sk) and snapshot date, customers with a purchase in the
--              last rfm_lookback_days (365) only
--   Readers  : v_customer_features_latest
--   Notes    : score thresholds are quintiles of the snapshot (approxQuantile), so scores are relative to the
--              customer base of that day. Bucketed by customer_sk for the Hive side joins of the legacy scoring
--              extract, the Spark writer does not keep the bucket layout.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.customer_rfm_daily (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the current customer version',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    recency_days                INT             COMMENT 'Days from the last purchase to snapshot_dt',
    frequency_90d               INT             COMMENT 'Purchase transactions in the 90 days ending on snapshot_dt',
    frequency_365d              INT             COMMENT 'Purchase transactions in the 365 days ending on snapshot_dt',
    monetary_90d                DECIMAL(18,2)   COMMENT 'Net sales in USD over the last 90 days, returns deducted',
    monetary_365d               DECIMAL(18,2)   COMMENT 'Net sales in USD over the last 365 days, returns deducted',
    avg_basket_value_365d       DECIMAL(18,2)   COMMENT 'monetary_365d divided by frequency_365d',
    r_score                     INT             COMMENT 'Recency score 1 to 5, 5 for the most recent buyers',
    f_score                     INT             COMMENT 'Frequency score 1 to 5, 5 for the most frequent buyers',
    m_score                     INT             COMMENT 'Monetary score 1 to 5, 5 for the highest spenders',
    rfm_segment                 STRING          COMMENT 'CHAMPIONS, LOYAL, POTENTIAL_LOYALIST, NEW, PROMISING, NEED_ATTENTION, AT_RISK, HIBERNATING or LOST',
    first_purchase_dt           DATE            COMMENT 'Date of the first purchase seen for the customer',
    last_purchase_dt            DATE            COMMENT 'Date of the most recent purchase',
    tenure_days                 INT             COMMENT 'Days between first_purchase_dt and snapshot_dt',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily recency, frequency and monetary scores and segments per customer'
PARTITIONED BY (
    snapshot_dt                 STRING          COMMENT 'Snapshot date (YYYY-MM-DD), metrics cover the window ending on this date'
)
CLUSTERED BY (customer_sk) INTO 32 BUCKETS
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/customer_rfm_daily'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_behavior_features
--   Grain    : one row per customer and snapshot date
--   Readers  : v_customer_features_latest
--   Notes    : channel_mix always carries the three channel keys (densified against the channel list), so a
--              customer who never bought online has WEB = 0.0 and APP = 0.0 instead of missing keys.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.customer_behavior_features (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the current customer version',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    channel_mix                 MAP<STRING,DOUBLE> COMMENT 'Share of 365 day net sales per channel (STORE, WEB, APP), values add up to 1',
    preferred_channel           STRING          COMMENT 'Channel with the highest share in channel_mix',
    category_share              MAP<STRING,DOUBLE> COMMENT 'Share of 365 day net sales per category_cd',
    top_category_cd             STRING          COMMENT 'Category with the highest share in category_share',
    distinct_categories_365d    INT             COMMENT 'Distinct categories bought in 365 days',
    distinct_stores_365d        INT             COMMENT 'Distinct stores shopped in 365 days',
    promo_purchase_ratio        DECIMAL(7,4)    COMMENT 'Share of purchased lines that carried a promotion, 365 days',
    return_rate_365d            DECIMAL(7,4)    COMMENT 'Returned units divided by purchased units, 365 days',
    avg_days_between_purchases  DECIMAL(10,2)   COMMENT 'Average gap in days between consecutive purchase dates, 365 days',
    web_sessions_30d            INT             COMMENT 'Non bot web and app sessions in the last 30 days',
    web_product_views_30d       INT             COMMENT 'Product views in the last 30 days',
    web_add_to_cart_30d         INT             COMMENT 'Add to cart events in the last 30 days',
    web_purchases_30d           INT             COMMENT 'Sessions with a purchase in the last 30 days',
    cart_abandon_rate_30d       DECIMAL(7,4)    COMMENT 'Sessions with add to cart but no purchase over sessions with add to cart, 30 days',
    web_conversion_rate_90d     DECIMAL(7,4)    COMMENT 'Sessions with a purchase over all sessions, 90 days',
    days_since_last_web_visit   INT             COMMENT 'Days since the last non bot session, null when never seen online',
    points_balance              BIGINT          COMMENT 'Loyalty points balance at snapshot_dt',
    points_redeemed_365d        BIGINT          COMMENT 'Points redeemed in the last 365 days, positive number',
    tier_changes_365d           INT             COMMENT 'Loyalty tier changes in the last 365 days',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily customer behaviour features: channel and category mix, returns, web funnel and loyalty activity'
PARTITIONED BY (
    snapshot_dt                 STRING          COMMENT 'Snapshot date (YYYY-MM-DD), metrics cover the windows ending on this date'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/customer_behavior_features'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_ltv_history
--   Grain    : one row per customer and month since the first purchase (dense customer x month grid)
--   Readers  : v_customer_features_latest, scoring/champion_challenger.py (churn labels), modelling notebooks
--   Notes    : the monthly run adds the new month, the rebuild mode recomputes all 60 months (heavy workload,
--              20 to 26 hours, config/heavy_jobs.yaml customer_ltv_rebuild).
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.customer_ltv_history (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the current customer version',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    cohort_month                STRING          COMMENT 'Month of the first purchase (YYYY-MM)',
    months_active               INT             COMMENT 'Months with at least one purchase since the first purchase',
    months_since_first_purchase INT             COMMENT 'Months from cohort_month to snapshot_month',
    cumulative_net_amt          DECIMAL(18,2)   COMMENT 'Net sales in USD from the first purchase to the end of snapshot_month',
    cumulative_margin_amt       DECIMAL(18,2)   COMMENT 'Gross margin in USD from the first purchase to the end of snapshot_month',
    trailing_12m_net_amt        DECIMAL(18,2)   COMMENT 'Net sales in USD over the 12 months ending with snapshot_month',
    trailing_12m_margin_amt     DECIMAL(18,2)   COMMENT 'Gross margin in USD over the 12 months ending with snapshot_month',
    trailing_12m_txn_cnt        INT             COMMENT 'Purchase transactions over the 12 months ending with snapshot_month',
    predicted_ltv_36m           DECIMAL(18,2)   COMMENT 'Predicted customer value in USD over the next 36 months (heuristic model)',
    ltv_decile                  INT             COMMENT 'Decile of predicted_ltv_36m within the snapshot month, 10 is the highest',
    churn_flag_next_90d         BOOLEAN         COMMENT 'Label: no purchase in the 90 days after snapshot_month, null while not yet observable',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Monthly customer value history with cumulative and trailing metrics, LTV prediction and churn label'
PARTITIONED BY (
    snapshot_month              STRING          COMMENT 'Snapshot month (YYYY-MM), metrics as of the last day of the month'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/customer_ltv_history'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- product_demand_features
--   Grain    : one row per SKU, store and retail week (Sunday to Saturday)
--   Readers  : scoring/demand_forecast_scoring.py, analytics/inventory_health.py
--   Notes    : lags and moving windows are computed over the dense week grid, weeks without sales count as 0.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.product_demand_features (
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid at the end of the week',
    sku_id                      STRING          COMMENT 'Item SKU',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store',
    store_id                    STRING          COMMENT 'Store id',
    category_cd                 STRING          COMMENT 'Category of the SKU',
    units_sold_wk               INT             COMMENT 'Net units sold in the week, returns deducted',
    net_amt_wk                  DECIMAL(18,2)   COMMENT 'Net sales in USD of the week',
    units_lag_1w                INT             COMMENT 'Units sold one week earlier',
    units_lag_2w                INT             COMMENT 'Units sold two weeks earlier',
    units_lag_4w                INT             COMMENT 'Units sold four weeks earlier',
    units_lag_52w               INT             COMMENT 'Units sold 52 weeks earlier (same retail week last year)',
    units_ma_4w                 DECIMAL(12,4)   COMMENT 'Average weekly units over the last 4 weeks including the current one',
    units_ma_13w                DECIMAL(12,4)   COMMENT 'Average weekly units over the last 13 weeks including the current one',
    units_std_13w               DECIMAL(12,4)   COMMENT 'Standard deviation of weekly units over the last 13 weeks',
    avg_effective_price         DECIMAL(18,2)   COMMENT 'Average effective price of the week from bridge_price_promo_daily',
    promo_days_in_week          INT             COMMENT 'Days of the week with an active promotion',
    stockout_days_in_week       INT             COMMENT 'Days of the week the SKU was out of stock in the store',
    holiday_flag                BOOLEAN         COMMENT 'True when the week contains a retail holiday',
    seasonality_index           DECIMAL(10,6)   COMMENT 'Week of year demand index of the category over 3 years, 1.0 is an average week',
    trend_slope_13w             DECIMAL(12,6)   COMMENT 'Slope of a linear fit of weekly units over the last 13 weeks',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Weekly SKU x store demand features (lags, moving statistics, price, promo, stockout, seasonality)'
PARTITIONED BY (
    week_start_dt               STRING          COMMENT 'Sunday that starts the retail week (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/product_demand_features'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- store_performance_features
--   Grain    : one row per store and fiscal period, written once the period has ended
--   Readers  : features/basket_affinity.py, features/price_elasticity.py, analytics/store_clustering.py,
--              sql/marts/mart_exec_kpi_dashboard.hql, heavy SQL in sql/marts
--   Notes    : store_cluster_id comes from analytics.store_clustering.assign_store_clusters with the published
--              centroids (store_clustering_kmeans, k = 6), clusters are only re-trained on request.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.store_performance_features (
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store',
    store_id                    STRING          COMMENT 'Store id',
    net_sales_amt               DECIMAL(18,2)   COMMENT 'Net sales of the fiscal period in USD',
    comp_sales_growth_pct       DECIMAL(9,4)    COMMENT 'Net sales growth against the same period last year in percent, null for non comparable stores',
    txn_count                   BIGINT          COMMENT 'Sales transactions in the period',
    avg_ticket                  DECIMAL(18,2)   COMMENT 'net_sales_amt divided by txn_count',
    units_per_txn               DECIMAL(9,4)    COMMENT 'Units sold per transaction',
    margin_pct                  DECIMAL(9,4)    COMMENT 'Gross margin over net sales in percent',
    return_rate                 DECIMAL(9,4)    COMMENT 'Refunds over net sales, fraction',
    stockout_rate               DECIMAL(9,4)    COMMENT 'Share of SKU x day positions out of stock, fraction',
    loyalty_penetration_pct     DECIMAL(9,4)    COMMENT 'Share of transactions with a loyalty id in percent',
    sales_per_sqft              DECIMAL(12,4)   COMMENT 'Net sales per square foot of selling area',
    store_cluster_id            INT             COMMENT 'Store cluster 0 to 5 assigned with the published centroids',
    cluster_label               STRING          COMMENT 'Business name of the cluster, for example urban convenience',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Store KPIs per fiscal period with comparable growth and store cluster assignment'
PARTITIONED BY (
    fiscal_period_id            STRING          COMMENT 'Fiscal period label, for example FY2023P12'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/store_performance_features'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- basket_affinity_pairs
--   Grain    : one row per ordered SKU pair (antecedent, consequent), store cluster and fiscal period
--   Readers  : sql/marts/mart_market_basket_recommendations.hql, analytics/market_basket_mart.py
--   Notes    : rolling 13 fiscal periods of baskets, pairs below the support and lift floors are pruned. The Hive
--              full history mode (heavy_basket_affinity_history.hql, about 26 hours) writes the bucket layout,
--              the Spark job does not. Both directions of a pair are stored.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.basket_affinity_pairs (
    antecedent_sku              STRING          COMMENT 'SKU on the left side of the rule, already in the basket',
    consequent_sku              STRING          COMMENT 'SKU on the right side of the rule, bought together with the antecedent',
    antecedent_category_cd      STRING          COMMENT 'Category of the antecedent SKU',
    consequent_category_cd      STRING          COMMENT 'Category of the consequent SKU',
    store_cluster_id            INT             COMMENT 'Store cluster of the baskets the pair was counted in',
    pair_txn_count              BIGINT          COMMENT 'Baskets containing both SKUs',
    antecedent_txn_count        BIGINT          COMMENT 'Baskets containing the antecedent SKU',
    consequent_txn_count        BIGINT          COMMENT 'Baskets containing the consequent SKU',
    total_txn_count             BIGINT          COMMENT 'Baskets of the period and store cluster with 2 to 40 items',
    support                     DOUBLE          COMMENT 'pair_txn_count divided by total_txn_count',
    confidence                  DOUBLE          COMMENT 'pair_txn_count divided by antecedent_txn_count',
    lift                        DOUBLE          COMMENT 'confidence divided by the support of the consequent',
    conviction                  DOUBLE          COMMENT '(1 - consequent support) divided by (1 - confidence), null when confidence is 1',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Market basket association rules between SKU pairs per store cluster and fiscal period'
PARTITIONED BY (
    period_id                   STRING          COMMENT 'Fiscal period label of the last period in the window, for example FY2023P12'
)
CLUSTERED BY (antecedent_sku) INTO 256 BUCKETS
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/basket_affinity_pairs'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- price_elasticity_features
--   Grain    : one row per SKU and store cluster and as-of week (52 week estimation window ending that week)
--   Readers  : analytics/promo_effectiveness.py, sql/marts/mart_promo_effectiveness.hql,
--              scoring/demand_forecast_scoring.py
--   Notes    : estimates with fewer than 12 valid weeks or a weak fit are kept with elasticity_band INVALID so that
--              consumers can tell a missing SKU from an unusable estimate.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.price_elasticity_features (
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version valid at the as-of week',
    sku_id                      STRING          COMMENT 'Item SKU',
    category_cd                 STRING          COMMENT 'Category of the SKU',
    store_cluster_id            INT             COMMENT 'Store cluster the estimate was fitted on',
    weeks_observed              INT             COMMENT 'Weeks with valid price and quantity observations in the window',
    avg_price                   DECIMAL(18,2)   COMMENT 'Average weekly effective price over the window',
    price_cv                    DECIMAL(12,6)   COMMENT 'Coefficient of variation of the weekly price',
    elasticity_coef             DOUBLE          COMMENT 'Own price elasticity, slope of log units on log price',
    elasticity_std_err          DOUBLE          COMMENT 'Standard error of elasticity_coef',
    r_squared                   DOUBLE          COMMENT 'Coefficient of determination of the log-log fit',
    promo_lift_pct              DOUBLE          COMMENT 'Average unit lift in promotion weeks over non promotion weeks in percent',
    cross_elasticity_top_sku    STRING          COMMENT 'Substitute SKU of the same subcategory with the strongest cross elasticity',
    cross_elasticity_coef       DOUBLE          COMMENT 'Cross price elasticity against cross_elasticity_top_sku',
    elasticity_band             STRING          COMMENT 'INELASTIC, UNIT_ELASTIC, ELASTIC, HIGHLY_ELASTIC or INVALID',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Weekly own and cross price elasticity estimates per SKU and store cluster'
PARTITIONED BY (
    as_of_week                  STRING          COMMENT 'Sunday of the last week of the estimation window (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/features/price_elasticity_features'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- RDE-2051: environments created before the change still declare 64 buckets. Metadata only, the next full
-- history run of heavy_basket_affinity_history.hql rewrites the files in the new layout.
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_features.basket_affinity_pairs CLUSTERED BY (antecedent_sku) INTO 256 BUCKETS;

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_features.customer_rfm_daily SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_features.customer_behavior_features SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_features.customer_ltv_history SET TBLPROPERTIES ('synthmart.pii'='false');
