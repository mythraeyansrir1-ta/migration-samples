# `synth_mart` — data dictionary

Mart layer. Managed Parquet tables and Impala views serving reporting, dashboards and downstream applications.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`daily_store_sales`](#synth_martdaily_store_sales) | managed | PARQUET | sale_dt | — | `/user/hive/warehouse/synth_mart.db/daily_store_sales` |
| [`weekly_category_performance`](#synth_martweekly_category_performance) | managed | PARQUET | week_start_dt | — | `/user/hive/warehouse/synth_mart.db/weekly_category_performance` |
| [`customer_360`](#synth_martcustomer_360) | managed | PARQUET | snapshot_dt | — | `/user/hive/warehouse/synth_mart.db/customer_360` |
| [`customer_model_scores`](#synth_martcustomer_model_scores) | managed | PARQUET | score_dt, model_family | — | `/user/hive/warehouse/synth_mart.db/customer_model_scores` |
| [`demand_forecast`](#synth_martdemand_forecast) | managed | PARQUET | forecast_run_dt | — | `/user/hive/warehouse/synth_mart.db/demand_forecast` |
| [`promo_effectiveness`](#synth_martpromo_effectiveness) | managed | PARQUET | promo_end_month | — | `/user/hive/warehouse/synth_mart.db/promo_effectiveness` |
| [`inventory_health`](#synth_martinventory_health) | managed | PARQUET | snapshot_dt | — | `/user/hive/warehouse/synth_mart.db/inventory_health` |
| [`margin_summary`](#synth_martmargin_summary) | managed | PARQUET | fiscal_period_id | — | `/user/hive/warehouse/synth_mart.db/margin_summary` |
| [`market_basket_recommendations`](#synth_martmarket_basket_recommendations) | managed | PARQUET | period_id | — | `/user/hive/warehouse/synth_mart.db/market_basket_recommendations` |
| [`exec_kpi_dashboard`](#synth_martexec_kpi_dashboard) | managed | PARQUET | report_dt | — | `/user/hive/warehouse/synth_mart.db/exec_kpi_dashboard` |
| [`v_exec_kpi_latest`](#synth_martv_exec_kpi_latest) | view | — | — | — | impala view |
| [`v_store_sales_wow`](#synth_martv_store_sales_wow) | view | — | — | — | impala view |

## `synth_mart.daily_store_sales`

Daily sales, margin and returns per store and channel with comparable last year sales

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_daily_store_sales.hql`
- **Read by:** `sql/maintenance/compute_stats_impala.sql`, `sql/marts/impala_daily_flash_sales.sql`, `sql/marts/mart_daily_store_sales.hql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/views/v_store_sales_wow.sql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.reporting.daily_sales_report:DailySalesReportJob`
- **Pipelines:** daily_sales, data_quality, exec_kpi, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_id` | `STRING` | Store id |
| 2 | `store_name` | `STRING` | Store name |
| 3 | `region_cd` | `STRING` | Region code: R01, R02, R03, R04 or ONL |
| 4 | `district_cd` | `STRING` | Sales district |
| 5 | `store_format` | `STRING` | Store format: HYPER, SUPER, EXPRESS or ONLINE_DC |
| 6 | `channel` | `STRING` | Sales channel: STORE, WEB or APP |
| 7 | `txn_count` | `BIGINT` | Sales transactions (returns excluded) |
| 8 | `unit_count` | `BIGINT` | Units sold |
| 9 | `gross_amt` | `DECIMAL(18,2)` | Gross sales in USD before discounts |
| 10 | `discount_amt` | `DECIMAL(18,2)` | Line and transaction discounts in USD |
| 11 | `net_amt` | `DECIMAL(18,2)` | Net sales in USD after discounts |
| 12 | `tax_amt` | `DECIMAL(18,2)` | Sales tax in USD |
| 13 | `cost_amt` | `DECIMAL(18,2)` | Cost of goods sold in USD |
| 14 | `margin_amt` | `DECIMAL(18,2)` | Gross margin in USD |
| 15 | `margin_pct` | `DECIMAL(9,4)` | margin_amt over net_amt in percent |
| 16 | `return_amt` | `DECIMAL(18,2)` | Refunds in USD of returns accepted on the date |
| 17 | `net_after_returns_amt` | `DECIMAL(18,2)` | net_amt minus return_amt |
| 18 | `avg_ticket` | `DECIMAL(18,2)` | net_amt divided by txn_count |
| 19 | `loyalty_txn_pct` | `DECIMAL(9,4)` | Share of transactions with a loyalty id in percent |
| 20 | `promo_sales_pct` | `DECIMAL(9,4)` | Share of net sales from promoted lines in percent |
| 21 | `ly_net_amt` | `DECIMAL(18,2)` | Net sales of the comparable date last year (sale_dt minus 364 days) |
| 22 | `yoy_growth_pct` | `DECIMAL(9,4)` | Growth of net_amt against ly_net_amt in percent, null without last year sales |
| 23 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `sale_dt` | `STRING` | Business date (YYYY-MM-DD) (partition column) |

## `synth_mart.weekly_category_performance`

Weekly category performance per region and channel with ranks, shares and growth rates

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_weekly_category_performance.hql`
- **Read by:** `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/marts/mart_weekly_category_performance.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.reporting.weekly_category_report:WeeklyCategoryReportJob`
- **Pipelines:** daily_sales, exec_kpi, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `dept_cd` | `STRING` | Department code |
| 2 | `dept_name` | `STRING` | Department name |
| 3 | `category_cd` | `STRING` | Category code |
| 4 | `category_name` | `STRING` | Category name |
| 5 | `region_cd` | `STRING` | Region code |
| 6 | `channel` | `STRING` | Sales channel: STORE, WEB or APP |
| 7 | `net_amt` | `DECIMAL(18,2)` | Net sales in USD of the week |
| 8 | `units` | `BIGINT` | Units sold in the week |
| 9 | `margin_amt` | `DECIMAL(18,2)` | Gross margin in USD |
| 10 | `margin_pct` | `DECIMAL(9,4)` | margin_amt over net_amt in percent |
| 11 | `promo_net_amt` | `DECIMAL(18,2)` | Net sales of promoted lines in USD |
| 12 | `promo_share_pct` | `DECIMAL(9,4)` | promo_net_amt over net_amt in percent |
| 13 | `return_amt` | `DECIMAL(18,2)` | Refunds in USD for the category in the week |
| 14 | `return_rate` | `DECIMAL(9,4)` | return_amt over net_amt, fraction |
| 15 | `stockout_rate` | `DECIMAL(9,4)` | Share of store x SKU x day positions of the category out of stock, fraction |
| 16 | `net_amt_rank_in_dept` | `INT` | Rank of the category by net_amt within its department, region and channel |
| 17 | `share_of_dept_pct` | `DECIMAL(9,4)` | Share of the department net sales in percent |
| 18 | `wow_growth_pct` | `DECIMAL(9,4)` | Net sales growth against the previous week in percent |
| 19 | `yoy_growth_pct` | `DECIMAL(9,4)` | Net sales growth against the same retail week last year in percent |
| 20 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `week_start_dt` | `STRING` | Sunday that starts the retail week (YYYY-MM-DD) (partition column) |

## `synth_mart.customer_360`

Customer 360 snapshot combining profile, RFM, behaviour, LTV and model scores with the next best action

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_customer_360.hql`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`
- **Read by:** `sql/marts/mart_customer_360.hql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.reporting.customer_insights_report:CustomerInsightsReportJob`, `store_analytics.reporting.jdbc_report_publisher:JdbcReportPublisherJob`
- **Pipelines:** customer_360, data_quality, exec_kpi, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the current customer version |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id |
| 3 | `customer_ref` | `STRING` | CRM customer reference |
| 4 | `age_band` | `STRING` | Age band: 18-24 to 65+ or UNKNOWN |
| 5 | `gender_cd` | `STRING` | Self declared gender: F, M, X or U |
| 6 | `region_cd` | `STRING` | Region of the home address |
| 7 | `preferred_store_id` | `STRING` | Home store chosen by the member |
| 8 | `loyalty_tier` | `STRING` | Loyalty tier: BASIC, SILVER, GOLD or PLATINUM |
| 9 | `enrollment_date` | `DATE` | SynthRewards enrollment date |
| 10 | `tenure_days` | `INT` | Days since the first purchase |
| 11 | `rfm_segment` | `STRING` | RFM segment of the latest RFM snapshot |
| 12 | `r_score` | `INT` | Recency score 1 to 5 |
| 13 | `f_score` | `INT` | Frequency score 1 to 5 |
| 14 | `m_score` | `INT` | Monetary score 1 to 5 |
| 15 | `monetary_365d` | `DECIMAL(18,2)` | Net sales in USD over the last 365 days |
| 16 | `frequency_365d` | `INT` | Purchase transactions over the last 365 days |
| 17 | `preferred_channel` | `STRING` | Channel with the highest share of net sales |
| 18 | `top_category_cd` | `STRING` | Category with the highest share of net sales |
| 19 | `promo_purchase_ratio` | `DECIMAL(7,4)` | Share of purchased lines that carried a promotion, fraction |
| 20 | `return_rate_365d` | `DECIMAL(7,4)` | Returned units over purchased units, fraction |
| 21 | `web_conversion_rate_90d` | `DECIMAL(7,4)` | Sessions with a purchase over all sessions in 90 days, fraction |
| 22 | `cart_abandon_rate_30d` | `DECIMAL(7,4)` | Abandoned carts over carts in 30 days, fraction |
| 23 | `points_balance` | `BIGINT` | Loyalty points balance |
| 24 | `predicted_ltv_36m` | `DECIMAL(18,2)` | Predicted customer value in USD over the next 36 months |
| 25 | `ltv_decile` | `INT` | Decile of predicted_ltv_36m, 10 is the highest |
| 26 | `churn_score` | `DOUBLE` | Churn probability 0 to 1 from the champion churn model |
| 27 | `churn_risk_band` | `STRING` | Churn risk band: LOW, MEDIUM, HIGH or CRITICAL |
| 28 | `propensity_top_category` | `STRING` | Department with the highest purchase propensity |
| 29 | `propensity_top_score` | `DOUBLE` | Propensity score 0 to 1 of propensity_top_category |
| 30 | `customer_segment` | `STRING` | Marketing segment derived from RFM segment, value and churn risk |
| 31 | `marketing_opt_in` | `BOOLEAN` | Marketing consent of the current customer version |
| 32 | `next_best_action` | `STRING` | Next best action code chosen by the customer 360 rules |
| 33 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_dt` | `STRING` | Snapshot date (YYYY-MM-DD) (partition column) |

## `synth_mart.customer_model_scores`

Customer level model scores per model family, champion and challenger versions

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `store_analytics.scoring.churn_scoring:ChurnScoringJob`, `store_analytics.scoring.legacy_mllib_scoring:LegacyMllibPropensityJob`, `store_analytics.scoring.propensity_scoring:PropensityScoringJob`
- **Read by:** `sql/marts/mart_customer_360.hql`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.model_drift_monitor:ModelDriftMonitorJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.reporting.customer_insights_report:CustomerInsightsReportJob`, `store_analytics.scoring.champion_challenger:ChampionChallengerJob`, `store_analytics.scoring.score_publisher:ScorePublishJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the scored customer version |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id |
| 3 | `model_name` | `STRING` | Model name as registered in config/models.yaml, for example churn_gbt |
| 4 | `model_version` | `STRING` | Model version used for the score, for example 4.2.0 |
| 5 | `score` | `DOUBLE` | Calibrated score 0 to 1, highest class score for multi class models |
| 6 | `score_band` | `STRING` | Score band from the model score_bands: LOW, MEDIUM, HIGH or CRITICAL |
| 7 | `score_details` | `MAP<STRING,DOUBLE>` | Per class scores of multi class models, raw and calibrated score for binary models |
| 8 | `top_drivers` | `ARRAY<STRUCT<FEATURE:STRING,CONTRIBUTION:DOUBLE>>` | Features contributing most to the score with their contribution |
| 9 | `is_champion` | `BOOLEAN` | True for the champion version, false for challenger shadow scores |
| 10 | `scored_ts` | `TIMESTAMP` | Time the scoring job produced the score |
| 11 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `score_dt` | `STRING` | Scoring date (YYYY-MM-DD) (partition column) |
| P | `model_family` | `STRING` | Model family: churn, propensity or propensity_legacy (partition column) |

## `synth_mart.demand_forecast`

Weekly unit demand forecast per SKU and store for the next 8 weeks

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `store_analytics.scoring.demand_forecast_scoring:DemandForecastScoringJob`
- **Read by:** `sql/marts/mart_demand_forecast_accuracy.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.model_drift_monitor:ModelDriftMonitorJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** data_quality, exec_kpi, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `BIGINT` | Surrogate key of the product version at forecast time |
| 2 | `sku_id` | `STRING` | Item SKU |
| 3 | `store_sk` | `BIGINT` | Surrogate key of the store |
| 4 | `store_id` | `STRING` | Store id |
| 5 | `forecast_week_start_dt` | `STRING` | Sunday of the forecast week (YYYY-MM-DD) |
| 6 | `horizon_week` | `INT` | Weeks ahead of the forecast run, 1 to 8 |
| 7 | `forecast_units` | `DOUBLE` | Point forecast of units sold in the week |
| 8 | `forecast_lower` | `DOUBLE` | Lower bound of the prediction interval |
| 9 | `forecast_upper` | `DOUBLE` | Upper bound of the prediction interval |
| 10 | `price_adjustment_factor` | `DOUBLE` | Multiplier for planned price changes from the elasticity estimate, 1.0 without change |
| 11 | `model_name` | `STRING` | Forecast model name, for example demand_gbt |
| 12 | `model_version` | `STRING` | Forecast model version |
| 13 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `forecast_run_dt` | `STRING` | Date of the forecast run (YYYY-MM-DD), weekly on Sunday (partition column) |

## `synth_mart.promo_effectiveness`

Promotion effectiveness per promotion, category and region: uplift, halo, cannibalization and ROI

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_promo_effectiveness.hql`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`
- **Read by:** `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/marts/mart_promo_effectiveness.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.reporting.promo_report:PromoReportJob`
- **Pipelines:** data_quality, exec_kpi, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `promo_id` | `STRING` | Promotion id |
| 2 | `promo_name` | `STRING` | Marketing name of the promotion |
| 3 | `promo_type` | `STRING` | Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER |
| 4 | `category_cd` | `STRING` | Category of the promoted SKUs |
| 5 | `region_cd` | `STRING` | Region code |
| 6 | `promo_days` | `INT` | Days the promotion ran in the region |
| 7 | `baseline_units` | `DOUBLE` | Expected units without the promotion (pre period baseline, seasonality adjusted) |
| 8 | `promo_units` | `BIGINT` | Units sold during the promotion |
| 9 | `incremental_units` | `DOUBLE` | promo_units minus baseline_units |
| 10 | `uplift_pct` | `DOUBLE` | incremental_units over baseline_units in percent |
| 11 | `baseline_net_amt` | `DECIMAL(18,2)` | Expected net sales in USD without the promotion |
| 12 | `promo_net_amt` | `DECIMAL(18,2)` | Net sales in USD during the promotion |
| 13 | `incremental_net_amt` | `DECIMAL(18,2)` | promo_net_amt minus baseline_net_amt |
| 14 | `incremental_margin_amt` | `DECIMAL(18,2)` | Incremental gross margin in USD |
| 15 | `discount_cost_amt` | `DECIMAL(18,2)` | Discount given away in USD (regular minus effective price times units) |
| 16 | `supplier_funding_amt` | `DECIMAL(18,2)` | Supplier co-funding of the discount in USD |
| 17 | `roi` | `DOUBLE` | Return on the net discount investment of the promotion |
| 18 | `halo_net_amt` | `DECIMAL(18,2)` | Incremental net sales of related non promoted SKUs |
| 19 | `cannibalization_net_amt` | `DECIMAL(18,2)` | Net sales lost by substitute SKUs during the promotion |
| 20 | `post_promo_dip_pct` | `DOUBLE` | Drop of units after the promotion against baseline in percent |
| 21 | `avg_elasticity` | `DOUBLE` | Average own price elasticity of the promoted SKUs |
| 22 | `effectiveness_band` | `STRING` | Effectiveness band from roi and uplift |
| 23 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `promo_end_month` | `STRING` | Month the promotion ended (YYYY-MM) (partition column) |

## `synth_mart.inventory_health`

Daily inventory health per store and SKU: classification, stockout risk, overstock and reorder advice

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `store_analytics.analytics.inventory_health:InventoryHealthJob`
- **Read by:** `sql/marts/impala_inventory_exceptions.sql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.reporting.inventory_exception_report:InventoryExceptionReportJob`
- **Pipelines:** data_quality, exec_kpi, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_id` | `STRING` | Store id |
| 2 | `sku_id` | `STRING` | Item SKU |
| 3 | `category_cd` | `STRING` | Category of the SKU |
| 4 | `abc_class` | `STRING` | ABC class by cumulative sales share: A, B or C |
| 5 | `xyz_class` | `STRING` | XYZ class by demand variability: X, Y or Z |
| 6 | `on_hand_qty` | `INT` | Units on hand |
| 7 | `available_qty` | `INT` | Sellable units |
| 8 | `days_of_supply` | `DECIMAL(10,2)` | Days the available stock lasts at the trailing sales rate |
| 9 | `forecast_units_next_4w` | `DOUBLE` | Forecast units for the next 4 weeks |
| 10 | `projected_stockout_date` | `DATE` | Date the stock runs out at forecast demand, null beyond the horizon |
| 11 | `stockout_risk_band` | `STRING` | Stockout risk band: LOW, MEDIUM, HIGH or CRITICAL |
| 12 | `overstock_flag` | `BOOLEAN` | True when stock covers far more than the forecast horizon |
| 13 | `aged_inventory_flag` | `BOOLEAN` | True when the stock did not move for a long period |
| 14 | `reorder_point` | `INT` | Reorder point in units (lead time demand plus safety stock) |
| 15 | `recommended_order_qty` | `INT` | Recommended order quantity in units, rounded to the supplier minimum |
| 16 | `supplier_id` | `STRING` | Primary supplier of the SKU |
| 17 | `supplier_lead_time_days` | `INT` | Supplier lead time in days |
| 18 | `avg_fill_rate_90d` | `DECIMAL(7,4)` | Received over shipped units in 90 days, fraction |
| 19 | `late_shipment_rate_90d` | `DECIMAL(7,4)` | Share of shipments arriving late in 90 days, fraction |
| 20 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_dt` | `STRING` | Inventory snapshot date (YYYY-MM-DD) (partition column) |

## `synth_mart.margin_summary`

Fiscal period margin bridge by region, store format, category and channel for finance

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_margin_summary.hql`
- **Read by:** `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/marts/mart_margin_summary.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.margin_analysis:MarginAnalysisJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.reporting.finance_margin_report:FinanceMarginReportJob`
- **Pipelines:** data_quality, exec_kpi, finance_margin, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `region_cd` | `STRING` | Region code |
| 2 | `store_format` | `STRING` | Store format |
| 3 | `dept_cd` | `STRING` | Department code |
| 4 | `category_cd` | `STRING` | Category code |
| 5 | `channel` | `STRING` | Sales channel: STORE, WEB or APP |
| 6 | `gross_sales_amt` | `DECIMAL(18,2)` | Gross sales in USD before discounts |
| 7 | `discount_amt` | `DECIMAL(18,2)` | Discounts in USD |
| 8 | `net_sales_amt` | `DECIMAL(18,2)` | Net sales in USD |
| 9 | `returns_amt` | `DECIMAL(18,2)` | Refunds in USD |
| 10 | `cogs_amt` | `DECIMAL(18,2)` | Cost of goods sold in USD |
| 11 | `gross_margin_amt` | `DECIMAL(18,2)` | Gross margin in USD after returns |
| 12 | `gross_margin_pct` | `DECIMAL(9,4)` | gross_margin_amt over net_sales_amt in percent |
| 13 | `promo_funding_amt` | `DECIMAL(18,2)` | Supplier promotion funding attributed to the period in USD |
| 14 | `shrink_proxy_amt` | `DECIMAL(18,2)` | Shrink estimate in USD from unexplained inventory losses |
| 15 | `net_margin_amt` | `DECIMAL(18,2)` | gross_margin_amt plus promo_funding_amt minus shrink_proxy_amt |
| 16 | `net_margin_pct` | `DECIMAL(9,4)` | net_margin_amt over net_sales_amt in percent |
| 17 | `ly_net_margin_pct` | `DECIMAL(9,4)` | net_margin_pct of the same fiscal period last year |
| 18 | `margin_bps_change` | `INT` | Change of net_margin_pct against last year in basis points |
| 19 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `fiscal_period_id` | `STRING` | Fiscal period label, for example FY2023P12 (partition column) |

## `synth_mart.market_basket_recommendations`

Top N product recommendations per anchor SKU and store cluster from basket affinity

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `sql/marts/mart_market_basket_recommendations.hql`, `store_analytics.analytics.market_basket_mart:MarketBasketMartJob`
- **Read by:** `sql/marts/mart_market_basket_recommendations.hql`, `store_analytics.analytics.market_basket_mart:MarketBasketMartJob`, `store_analytics.reporting.jdbc_report_publisher:JdbcReportPublisherJob`
- **Pipelines:** customer_360, maintenance, market_basket

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_cluster_id` | `INT` | Store cluster the recommendation applies to |
| 2 | `sku_id` | `STRING` | Anchor SKU (already in the basket) |
| 3 | `product_name` | `STRING` | Current name of the anchor SKU |
| 4 | `recommended_sku` | `STRING` | Recommended SKU |
| 5 | `recommended_product_name` | `STRING` | Current name of the recommended SKU |
| 6 | `rec_rank` | `INT` | Rank of the recommendation for the anchor, 1 is the strongest |
| 7 | `lift` | `DOUBLE` | Lift of the underlying association rule |
| 8 | `confidence` | `DOUBLE` | Confidence of the underlying association rule |
| 9 | `support` | `DOUBLE` | Support of the underlying association rule |
| 10 | `same_category_flag` | `BOOLEAN` | True when both SKUs belong to the same category |
| 11 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `period_id` | `STRING` | Fiscal period label of the basket window, for example FY2023P12 (partition column) |

## `synth_mart.exec_kpi_dashboard`

Executive KPI scorecard per report date with targets, last year values and RAG status

- **DDL:** `sql/ddl/mart/400_mart_tables.hql`
- **Written by:** `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`
- **Read by:** `sql/maintenance/compute_stats_impala.sql`, `sql/views/v_exec_kpi_latest.sql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.reporting.exec_dashboard_export:ExecDashboardExportJob`, `store_analytics.reporting.exec_dashboard_export:TableauExtractRefreshJob`
- **Pipelines:** data_quality, exec_kpi, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `kpi_group` | `STRING` | KPI group, for example SALES, MARGIN, CUSTOMER or INVENTORY |
| 2 | `kpi_name` | `STRING` | KPI code, for example net_sales_growth_pct |
| 3 | `region_cd` | `STRING` | Region code, ALL for the chain total |
| 4 | `channel` | `STRING` | Sales channel, ALL for the channel total |
| 5 | `kpi_value` | `DOUBLE` | KPI value for the report date |
| 6 | `kpi_value_ly` | `DOUBLE` | KPI value of the comparable date last year |
| 7 | `kpi_target` | `DOUBLE` | Target from business.kpi_targets |
| 8 | `variance_to_target_pct` | `DOUBLE` | Variance of kpi_value against kpi_target in percent |
| 9 | `yoy_change_pct` | `DOUBLE` | Change of kpi_value against kpi_value_ly in percent |
| 10 | `status_rag` | `STRING` | Status against target: GREEN, AMBER or RED |
| 11 | `kpi_detail` | `MAP<STRING,STRING>` | Context of the KPI value (numerator, denominator, drill down keys) |
| 12 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `report_dt` | `STRING` | Report date (YYYY-MM-DD) (partition column) |

## `synth_mart.v_exec_kpi_latest`

Executive KPI scorecard of the latest report date (Impala view)

- **DDL:** `sql/views/v_exec_kpi_latest.sql`
- **Built on:** `synth_mart.exec_kpi_dashboard`
- **Written by:** —
- **Read by:** `store_analytics.reporting.exec_dashboard_export:ExecDashboardExportJob`

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `kpi_group` | `—` | KPI group, for example SALES, MARGIN, CUSTOMER or INVENTORY |
| 2 | `kpi_name` | `—` | KPI code |
| 3 | `region_cd` | `—` | Region code, ALL for the chain total |
| 4 | `channel` | `—` | Sales channel, ALL for the channel total |
| 5 | `kpi_value` | `—` | KPI value of the latest report date |
| 6 | `kpi_value_ly` | `—` | KPI value of the comparable date last year |
| 7 | `kpi_target` | `—` | Target from business.kpi_targets |
| 8 | `variance_to_target_pct` | `—` | Variance against target in percent |
| 9 | `yoy_change_pct` | `—` | Change against last year in percent |
| 10 | `status_rag` | `—` | Status against target: GREEN, AMBER or RED |
| 11 | `status_sort` | `—` | Sort key of status_rag: 1 RED, 2 AMBER, 3 GREEN, 9 unknown |
| 12 | `load_ts` | `—` | Time the KPI row was written |
| 13 | `report_dt` | `—` | Report date (YYYY-MM-DD), the latest loaded |

## `synth_mart.v_store_sales_wow`

Weekly store and channel sales with week over week and year over year growth (Impala view)

- **DDL:** `sql/views/v_store_sales_wow.sql`
- **Built on:** `synth_mart.daily_store_sales`
- **Written by:** —
- **Read by:** `store_analytics.reporting.daily_sales_report:DailySalesReportJob`

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `week_start_dt` | `—` | Sunday that starts the retail week (YYYY-MM-DD) |
| 2 | `store_id` | `—` | Store id |
| 3 | `store_name` | `—` | Store name |
| 4 | `region_cd` | `—` | Region code |
| 5 | `district_cd` | `—` | Sales district |
| 6 | `store_format` | `—` | Store format |
| 7 | `channel` | `—` | Sales channel: STORE, WEB or APP |
| 8 | `days_in_week` | `—` | Daily partitions present for the week, 7 for a complete week |
| 9 | `txn_count` | `—` | Sales transactions of the week |
| 10 | `unit_count` | `—` | Units sold in the week |
| 11 | `gross_amt` | `—` | Gross sales in USD |
| 12 | `discount_amt` | `—` | Discounts in USD |
| 13 | `net_amt` | `—` | Net sales in USD |
| 14 | `cost_amt` | `—` | Cost of goods sold in USD |
| 15 | `margin_amt` | `—` | Gross margin in USD |
| 16 | `margin_pct` | `—` | margin_amt over net_amt in percent |
| 17 | `return_amt` | `—` | Refunds in USD |
| 18 | `net_after_returns_amt` | `—` | net_amt minus return_amt |
| 19 | `avg_ticket` | `—` | net_amt divided by txn_count |
| 20 | `ly_net_amt` | `—` | Net sales of the comparable days last year |
| 21 | `yoy_growth_pct` | `—` | Growth of net_amt against ly_net_amt in percent |
| 22 | `prev_week_net_amt` | `—` | Net sales of the previous week, null when that week is missing |
| 23 | `wow_change_amt` | `—` | net_amt minus prev_week_net_amt |
| 24 | `wow_growth_pct` | `—` | Week over week growth of net_amt in percent |
| 25 | `prev_week_txn_count` | `—` | Transactions of the previous week, null when that week is missing |
| 26 | `wow_txn_growth_pct` | `—` | Week over week growth of txn_count in percent |

