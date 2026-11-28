# `synth_features` — data dictionary

Feature layer. Customer, product, store and pricing features consumed by scoring, analytics and marts.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`customer_rfm_daily`](#synth_featurescustomer_rfm_daily) | external | PARQUET | snapshot_dt | customer_sk × 32 | `/data/synthmart/warehouse/features/customer_rfm_daily` |
| [`customer_behavior_features`](#synth_featurescustomer_behavior_features) | external | PARQUET | snapshot_dt | — | `/data/synthmart/warehouse/features/customer_behavior_features` |
| [`customer_ltv_history`](#synth_featurescustomer_ltv_history) | external | PARQUET | snapshot_month | — | `/data/synthmart/warehouse/features/customer_ltv_history` |
| [`product_demand_features`](#synth_featuresproduct_demand_features) | external | PARQUET | week_start_dt | — | `/data/synthmart/warehouse/features/product_demand_features` |
| [`store_performance_features`](#synth_featuresstore_performance_features) | external | PARQUET | fiscal_period_id | — | `/data/synthmart/warehouse/features/store_performance_features` |
| [`basket_affinity_pairs`](#synth_featuresbasket_affinity_pairs) | external | PARQUET | period_id | antecedent_sku × 256 | `/data/synthmart/warehouse/features/basket_affinity_pairs` |
| [`price_elasticity_features`](#synth_featuresprice_elasticity_features) | external | PARQUET | as_of_week | — | `/data/synthmart/warehouse/features/price_elasticity_features` |
| [`v_customer_features_latest`](#synth_featuresv_customer_features_latest) | view | — | — | — | hive view |

## `synth_features.customer_rfm_daily`

Daily recency, frequency and monetary scores and segments per customer

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `store_analytics.features.customer_rfm:CustomerRfmJob`
- **Read by:** `sql/views/v_customer_features_latest.hql`, `store_analytics.features.customer_rfm:CustomerRfmJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.model_drift_monitor:ModelDriftMonitorJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the current customer version |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id |
| 3 | `recency_days` | `INT` | Days from the last purchase to snapshot_dt |
| 4 | `frequency_90d` | `INT` | Purchase transactions in the 90 days ending on snapshot_dt |
| 5 | `frequency_365d` | `INT` | Purchase transactions in the 365 days ending on snapshot_dt |
| 6 | `monetary_90d` | `DECIMAL(18,2)` | Net sales in USD over the last 90 days, returns deducted |
| 7 | `monetary_365d` | `DECIMAL(18,2)` | Net sales in USD over the last 365 days, returns deducted |
| 8 | `avg_basket_value_365d` | `DECIMAL(18,2)` | monetary_365d divided by frequency_365d |
| 9 | `r_score` | `INT` | Recency score 1 to 5, 5 for the most recent buyers |
| 10 | `f_score` | `INT` | Frequency score 1 to 5, 5 for the most frequent buyers |
| 11 | `m_score` | `INT` | Monetary score 1 to 5, 5 for the highest spenders |
| 12 | `rfm_segment` | `STRING` | CHAMPIONS, LOYAL, POTENTIAL_LOYALIST, NEW, PROMISING, NEED_ATTENTION, AT_RISK, HIBERNATING or LOST |
| 13 | `first_purchase_dt` | `DATE` | Date of the first purchase seen for the customer |
| 14 | `last_purchase_dt` | `DATE` | Date of the most recent purchase |
| 15 | `tenure_days` | `INT` | Days between first_purchase_dt and snapshot_dt |
| 16 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_dt` | `STRING` | Snapshot date (YYYY-MM-DD), metrics cover the window ending on this date (partition column) |

## `synth_features.customer_behavior_features`

Daily customer behaviour features: channel and category mix, returns, web funnel and loyalty activity

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`
- **Read by:** `sql/views/v_customer_features_latest.hql`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.model_drift_monitor:ModelDriftMonitorJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the current customer version |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id |
| 3 | `channel_mix` | `MAP<STRING,DOUBLE>` | Share of 365 day net sales per channel (STORE, WEB, APP), values add up to 1 |
| 4 | `preferred_channel` | `STRING` | Channel with the highest share in channel_mix |
| 5 | `category_share` | `MAP<STRING,DOUBLE>` | Share of 365 day net sales per category_cd |
| 6 | `top_category_cd` | `STRING` | Category with the highest share in category_share |
| 7 | `distinct_categories_365d` | `INT` | Distinct categories bought in 365 days |
| 8 | `distinct_stores_365d` | `INT` | Distinct stores shopped in 365 days |
| 9 | `promo_purchase_ratio` | `DECIMAL(7,4)` | Share of purchased lines that carried a promotion, 365 days |
| 10 | `return_rate_365d` | `DECIMAL(7,4)` | Returned units divided by purchased units, 365 days |
| 11 | `avg_days_between_purchases` | `DECIMAL(10,2)` | Average gap in days between consecutive purchase dates, 365 days |
| 12 | `web_sessions_30d` | `INT` | Non bot web and app sessions in the last 30 days |
| 13 | `web_product_views_30d` | `INT` | Product views in the last 30 days |
| 14 | `web_add_to_cart_30d` | `INT` | Add to cart events in the last 30 days |
| 15 | `web_purchases_30d` | `INT` | Sessions with a purchase in the last 30 days |
| 16 | `cart_abandon_rate_30d` | `DECIMAL(7,4)` | Sessions with add to cart but no purchase over sessions with add to cart, 30 days |
| 17 | `web_conversion_rate_90d` | `DECIMAL(7,4)` | Sessions with a purchase over all sessions, 90 days |
| 18 | `days_since_last_web_visit` | `INT` | Days since the last non bot session, null when never seen online |
| 19 | `points_balance` | `BIGINT` | Loyalty points balance at snapshot_dt |
| 20 | `points_redeemed_365d` | `BIGINT` | Points redeemed in the last 365 days, positive number |
| 21 | `tier_changes_365d` | `INT` | Loyalty tier changes in the last 365 days |
| 22 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_dt` | `STRING` | Snapshot date (YYYY-MM-DD), metrics cover the windows ending on this date (partition column) |

## `synth_features.customer_ltv_history`

Monthly customer value history with cumulative and trailing metrics, LTV prediction and churn label

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `store_analytics.features.customer_ltv_history:CustomerLtvHistoryJob`
- **Read by:** `sql/views/v_customer_features_latest.hql`, `store_analytics.analytics.cohort_analysis:CohortAnalysisJob`, `store_analytics.features.customer_ltv_history:CustomerLtvHistoryJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.scoring.champion_challenger:ChampionChallengerJob`
- **Pipelines:** customer_360, customer_ltv, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the current customer version |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id |
| 3 | `cohort_month` | `STRING` | Month of the first purchase (YYYY-MM) |
| 4 | `months_active` | `INT` | Months with at least one purchase since the first purchase |
| 5 | `months_since_first_purchase` | `INT` | Months from cohort_month to snapshot_month |
| 6 | `cumulative_net_amt` | `DECIMAL(18,2)` | Net sales in USD from the first purchase to the end of snapshot_month |
| 7 | `cumulative_margin_amt` | `DECIMAL(18,2)` | Gross margin in USD from the first purchase to the end of snapshot_month |
| 8 | `trailing_12m_net_amt` | `DECIMAL(18,2)` | Net sales in USD over the 12 months ending with snapshot_month |
| 9 | `trailing_12m_margin_amt` | `DECIMAL(18,2)` | Gross margin in USD over the 12 months ending with snapshot_month |
| 10 | `trailing_12m_txn_cnt` | `INT` | Purchase transactions over the 12 months ending with snapshot_month |
| 11 | `predicted_ltv_36m` | `DECIMAL(18,2)` | Predicted customer value in USD over the next 36 months (heuristic model) |
| 12 | `ltv_decile` | `INT` | Decile of predicted_ltv_36m within the snapshot month, 10 is the highest |
| 13 | `churn_flag_next_90d` | `BOOLEAN` | Label: no purchase in the 90 days after snapshot_month, null while not yet observable |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_month` | `STRING` | Snapshot month (YYYY-MM), metrics as of the last day of the month (partition column) |

## `synth_features.product_demand_features`

Weekly SKU x store demand features (lags, moving statistics, price, promo, stockout, seasonality)

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`
- **Read by:** `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.scoring.demand_forecast_scoring:DemandForecastScoringJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `BIGINT` | Surrogate key of the product version valid at the end of the week |
| 2 | `sku_id` | `STRING` | Item SKU |
| 3 | `store_sk` | `BIGINT` | Surrogate key of the store |
| 4 | `store_id` | `STRING` | Store id |
| 5 | `category_cd` | `STRING` | Category of the SKU |
| 6 | `units_sold_wk` | `INT` | Net units sold in the week, returns deducted |
| 7 | `net_amt_wk` | `DECIMAL(18,2)` | Net sales in USD of the week |
| 8 | `units_lag_1w` | `INT` | Units sold one week earlier |
| 9 | `units_lag_2w` | `INT` | Units sold two weeks earlier |
| 10 | `units_lag_4w` | `INT` | Units sold four weeks earlier |
| 11 | `units_lag_52w` | `INT` | Units sold 52 weeks earlier (same retail week last year) |
| 12 | `units_ma_4w` | `DECIMAL(12,4)` | Average weekly units over the last 4 weeks including the current one |
| 13 | `units_ma_13w` | `DECIMAL(12,4)` | Average weekly units over the last 13 weeks including the current one |
| 14 | `units_std_13w` | `DECIMAL(12,4)` | Standard deviation of weekly units over the last 13 weeks |
| 15 | `avg_effective_price` | `DECIMAL(18,2)` | Average effective price of the week from bridge_price_promo_daily |
| 16 | `promo_days_in_week` | `INT` | Days of the week with an active promotion |
| 17 | `stockout_days_in_week` | `INT` | Days of the week the SKU was out of stock in the store |
| 18 | `holiday_flag` | `BOOLEAN` | True when the week contains a retail holiday |
| 19 | `seasonality_index` | `DECIMAL(10,6)` | Week of year demand index of the category over 3 years, 1.0 is an average week |
| 20 | `trend_slope_13w` | `DECIMAL(12,6)` | Slope of a linear fit of weekly units over the last 13 weeks |
| 21 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `week_start_dt` | `STRING` | Sunday that starts the retail week (YYYY-MM-DD) (partition column) |

## `synth_features.store_performance_features`

Store KPIs per fiscal period with comparable growth and store cluster assignment

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`
- **Read by:** `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.store_clustering:StoreClusteringJob`, `store_analytics.features.basket_affinity:BasketAffinityJob`, `store_analytics.features.price_elasticity:PriceElasticityJob`, `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, exec_kpi, maintenance, market_basket, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_sk` | `BIGINT` | Surrogate key of the store |
| 2 | `store_id` | `STRING` | Store id |
| 3 | `net_sales_amt` | `DECIMAL(18,2)` | Net sales of the fiscal period in USD |
| 4 | `comp_sales_growth_pct` | `DECIMAL(9,4)` | Net sales growth against the same period last year in percent, null for non comparable stores |
| 5 | `txn_count` | `BIGINT` | Sales transactions in the period |
| 6 | `avg_ticket` | `DECIMAL(18,2)` | net_sales_amt divided by txn_count |
| 7 | `units_per_txn` | `DECIMAL(9,4)` | Units sold per transaction |
| 8 | `margin_pct` | `DECIMAL(9,4)` | Gross margin over net sales in percent |
| 9 | `return_rate` | `DECIMAL(9,4)` | Refunds over net sales, fraction |
| 10 | `stockout_rate` | `DECIMAL(9,4)` | Share of SKU x day positions out of stock, fraction |
| 11 | `loyalty_penetration_pct` | `DECIMAL(9,4)` | Share of transactions with a loyalty id in percent |
| 12 | `sales_per_sqft` | `DECIMAL(12,4)` | Net sales per square foot of selling area |
| 13 | `store_cluster_id` | `INT` | Store cluster 0 to 5 assigned with the published centroids |
| 14 | `cluster_label` | `STRING` | Business name of the cluster, for example urban convenience |
| 15 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `fiscal_period_id` | `STRING` | Fiscal period label, for example FY2023P12 (partition column) |

## `synth_features.basket_affinity_pairs`

Market basket association rules between SKU pairs per store cluster and fiscal period

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `sql/marts/heavy_basket_affinity_history.hql`, `store_analytics.features.basket_affinity:BasketAffinityJob`
- **Read by:** `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/mart_market_basket_recommendations.hql`, `store_analytics.analytics.market_basket_mart:MarketBasketMartJob`, `store_analytics.features.basket_affinity:BasketAffinityJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, maintenance, market_basket

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `antecedent_sku` | `STRING` | SKU on the left side of the rule, already in the basket |
| 2 | `consequent_sku` | `STRING` | SKU on the right side of the rule, bought together with the antecedent |
| 3 | `antecedent_category_cd` | `STRING` | Category of the antecedent SKU |
| 4 | `consequent_category_cd` | `STRING` | Category of the consequent SKU |
| 5 | `store_cluster_id` | `INT` | Store cluster of the baskets the pair was counted in |
| 6 | `pair_txn_count` | `BIGINT` | Baskets containing both SKUs |
| 7 | `antecedent_txn_count` | `BIGINT` | Baskets containing the antecedent SKU |
| 8 | `consequent_txn_count` | `BIGINT` | Baskets containing the consequent SKU |
| 9 | `total_txn_count` | `BIGINT` | Baskets of the period and store cluster with 2 to 40 items |
| 10 | `support` | `DOUBLE` | pair_txn_count divided by total_txn_count |
| 11 | `confidence` | `DOUBLE` | pair_txn_count divided by antecedent_txn_count |
| 12 | `lift` | `DOUBLE` | confidence divided by the support of the consequent |
| 13 | `conviction` | `DOUBLE` | (1 - consequent support) divided by (1 - confidence), null when confidence is 1 |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `period_id` | `STRING` | Fiscal period label of the last period in the window, for example FY2023P12 (partition column) |

## `synth_features.price_elasticity_features`

Weekly own and cross price elasticity estimates per SKU and store cluster

- **DDL:** `sql/ddl/features/300_feature_tables.hql`
- **Written by:** `sql/marts/heavy_price_elasticity_backfill.hql`, `store_analytics.features.price_elasticity:PriceElasticityJob`
- **Read by:** `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/mart_promo_effectiveness.hql`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.features.price_elasticity:PriceElasticityJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.scoring.demand_forecast_scoring:DemandForecastScoringJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `BIGINT` | Surrogate key of the product version valid at the as-of week |
| 2 | `sku_id` | `STRING` | Item SKU |
| 3 | `category_cd` | `STRING` | Category of the SKU |
| 4 | `store_cluster_id` | `INT` | Store cluster the estimate was fitted on |
| 5 | `weeks_observed` | `INT` | Weeks with valid price and quantity observations in the window |
| 6 | `avg_price` | `DECIMAL(18,2)` | Average weekly effective price over the window |
| 7 | `price_cv` | `DECIMAL(12,6)` | Coefficient of variation of the weekly price |
| 8 | `elasticity_coef` | `DOUBLE` | Own price elasticity, slope of log units on log price |
| 9 | `elasticity_std_err` | `DOUBLE` | Standard error of elasticity_coef |
| 10 | `r_squared` | `DOUBLE` | Coefficient of determination of the log-log fit |
| 11 | `promo_lift_pct` | `DOUBLE` | Average unit lift in promotion weeks over non promotion weeks in percent |
| 12 | `cross_elasticity_top_sku` | `STRING` | Substitute SKU of the same subcategory with the strongest cross elasticity |
| 13 | `cross_elasticity_coef` | `DOUBLE` | Cross price elasticity against cross_elasticity_top_sku |
| 14 | `elasticity_band` | `STRING` | INELASTIC, UNIT_ELASTIC, ELASTIC, HIGHLY_ELASTIC or INVALID |
| 15 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `as_of_week` | `STRING` | Sunday of the last week of the estimation window (YYYY-MM-DD) (partition column) |

## `synth_features.v_customer_features_latest`

Latest customer feature vector (RFM, behaviour and LTV), one row per customer

- **DDL:** `sql/views/v_customer_features_latest.hql`
- **Built on:** `synth_features.customer_behavior_features`, `synth_features.customer_ltv_history`, `synth_features.customer_rfm_daily`
- **Written by:** —
- **Read by:** `sql/marts/mart_customer_360.hql`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`, `store_analytics.scoring.churn_scoring:ChurnScoringJob`, `store_analytics.scoring.legacy_mllib_scoring:LegacyMllibPropensityJob`, `store_analytics.scoring.propensity_scoring:PropensityScoringJob`
- **Pipelines:** customer_360

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `—` | Surrogate key of the current customer version |
| 2 | `loyalty_id` | `—` | SynthRewards member id |
| 3 | `recency_days` | `—` | Days from the last purchase to snapshot_dt |
| 4 | `frequency_90d` | `—` | Purchase transactions in 90 days |
| 5 | `frequency_365d` | `—` | Purchase transactions in 365 days |
| 6 | `monetary_90d` | `—` | Net sales in USD over 90 days |
| 7 | `monetary_365d` | `—` | Net sales in USD over 365 days |
| 8 | `avg_basket_value_365d` | `—` | Average basket value in USD over 365 days |
| 9 | `r_score` | `—` | Recency score 1 to 5 |
| 10 | `f_score` | `—` | Frequency score 1 to 5 |
| 11 | `m_score` | `—` | Monetary score 1 to 5 |
| 12 | `rfm_segment` | `—` | RFM segment |
| 13 | `first_purchase_dt` | `—` | Date of the first purchase |
| 14 | `last_purchase_dt` | `—` | Date of the most recent purchase |
| 15 | `tenure_days` | `—` | Days since the first purchase |
| 16 | `channel_mix` | `—` | Share of net sales per channel |
| 17 | `preferred_channel` | `—` | Channel with the highest share |
| 18 | `category_share` | `—` | Share of net sales per category |
| 19 | `top_category_cd` | `—` | Category with the highest share |
| 20 | `distinct_categories_365d` | `—` | Distinct categories bought in 365 days |
| 21 | `distinct_stores_365d` | `—` | Distinct stores shopped in 365 days |
| 22 | `promo_purchase_ratio` | `—` | Share of purchased lines with a promotion |
| 23 | `return_rate_365d` | `—` | Returned over purchased units in 365 days |
| 24 | `avg_days_between_purchases` | `—` | Average gap in days between purchase dates |
| 25 | `web_sessions_30d` | `—` | Non bot sessions in 30 days |
| 26 | `web_product_views_30d` | `—` | Product views in 30 days |
| 27 | `web_add_to_cart_30d` | `—` | Add to cart events in 30 days |
| 28 | `web_purchases_30d` | `—` | Sessions with a purchase in 30 days |
| 29 | `cart_abandon_rate_30d` | `—` | Cart abandonment rate in 30 days |
| 30 | `web_conversion_rate_90d` | `—` | Session conversion rate in 90 days |
| 31 | `days_since_last_web_visit` | `—` | Days since the last non bot session |
| 32 | `points_balance` | `—` | Loyalty points balance |
| 33 | `points_redeemed_365d` | `—` | Points redeemed in 365 days |
| 34 | `tier_changes_365d` | `—` | Loyalty tier changes in 365 days |
| 35 | `cohort_month` | `—` | Month of the first purchase (YYYY-MM), null without LTV row |
| 36 | `months_active` | `—` | Months with a purchase since the first purchase |
| 37 | `months_since_first_purchase` | `—` | Months from cohort_month to the LTV snapshot month |
| 38 | `cumulative_net_amt` | `—` | Lifetime net sales in USD |
| 39 | `cumulative_margin_amt` | `—` | Lifetime gross margin in USD |
| 40 | `trailing_12m_net_amt` | `—` | Net sales in USD over the trailing 12 months |
| 41 | `trailing_12m_margin_amt` | `—` | Gross margin in USD over the trailing 12 months |
| 42 | `trailing_12m_txn_cnt` | `—` | Purchase transactions over the trailing 12 months |
| 43 | `predicted_ltv_36m` | `—` | Predicted customer value in USD over the next 36 months |
| 44 | `ltv_decile` | `—` | Decile of predicted_ltv_36m, 10 is the highest |
| 45 | `churn_flag_next_90d` | `—` | Churn label of the LTV snapshot month, null while not observable |
| 46 | `snapshot_dt` | `—` | RFM snapshot date (YYYY-MM-DD) the row describes |
| 47 | `ltv_snapshot_month` | `—` | Snapshot month (YYYY-MM) of the LTV columns, null without LTV row |

