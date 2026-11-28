# `synth_core` — data dictionary

Conformed core layer. External Parquet dimensions (SCD1/SCD2) and facts shared by every downstream domain.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`dim_date`](#synth_coredim_date) | external | PARQUET | — | — | `/data/synthmart/warehouse/core/dim_date` |
| [`dim_store`](#synth_coredim_store) | external | PARQUET | — | — | `/data/synthmart/warehouse/core/dim_store` |
| [`dim_product`](#synth_coredim_product) | external | PARQUET | — | — | `/data/synthmart/warehouse/core/dim_product` |
| [`dim_customer`](#synth_coredim_customer) | external | PARQUET | — | loyalty_id × 64 | `/data/synthmart/warehouse/core/dim_customer` |
| [`dim_supplier`](#synth_coredim_supplier) | external | PARQUET | — | — | `/data/synthmart/warehouse/core/dim_supplier` |
| [`dim_promotion`](#synth_coredim_promotion) | external | PARQUET | — | — | `/data/synthmart/warehouse/core/dim_promotion` |
| [`fact_sales_line`](#synth_corefact_sales_line) | external | PARQUET | sale_dt | — | `/data/synthmart/warehouse/core/fact_sales_line` |
| [`fact_sales_txn`](#synth_corefact_sales_txn) | external | PARQUET | sale_dt | — | `/data/synthmart/warehouse/core/fact_sales_txn` |
| [`fact_returns`](#synth_corefact_returns) | external | PARQUET | return_dt | — | `/data/synthmart/warehouse/core/fact_returns` |
| [`fact_inventory_daily`](#synth_corefact_inventory_daily) | external | PARQUET | snapshot_dt | — | `/data/synthmart/warehouse/core/fact_inventory_daily` |
| [`fact_loyalty_ledger`](#synth_corefact_loyalty_ledger) | external | PARQUET | event_dt | — | `/data/synthmart/warehouse/core/fact_loyalty_ledger` |
| [`fact_web_sessions`](#synth_corefact_web_sessions) | external | PARQUET | session_dt | — | `/data/synthmart/warehouse/core/fact_web_sessions` |
| [`bridge_price_promo_daily`](#synth_corebridge_price_promo_daily) | external | PARQUET | calendar_dt | — | `/data/synthmart/warehouse/core/bridge_price_promo_daily` |
| [`v_customer_current`](#synth_corev_customer_current) | view | — | — | — | hive view |
| [`v_inventory_position_latest`](#synth_corev_inventory_position_latest) | view | — | — | — | hive view |
| [`v_product_current`](#synth_corev_product_current) | view | — | — | — | hive view |
| [`v_sales_enriched`](#synth_corev_sales_enriched) | view | — | — | — | hive view |

## `synth_core.dim_date`

Calendar and 4-5-4 fiscal calendar dimension, one row per date

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `sql/maintenance/rebuild_dim_date.hql`, `store_analytics.engineering.core.dim_date_builder:DimDateBuildJob`
- **Read by:** `sql/maintenance/rebuild_dim_date.hql`, `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/impala_daily_flash_sales.sql`, `sql/marts/mart_daily_store_sales.hql`, `sql/marts/mart_demand_forecast_accuracy.hql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/marts/mart_promo_effectiveness.hql`, `sql/marts/mart_weekly_category_performance.hql`, `sql/staging/stg_fx_rates_backfill.hql`, `sql/views/v_sales_enriched.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.engineering.core.dim_date_builder:DimDateBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.scoring.demand_forecast_scoring:DemandForecastScoringJob`
- **Pipelines:** daily_sales, data_quality, exec_kpi, inventory_replenishment, maintenance, market_basket, promo_pricing, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `date_sk` | `INT` | Surrogate key, the date as integer yyyymmdd (20240115) |
| 2 | `calendar_date` | `DATE` | Calendar date |
| 3 | `day_of_week` | `INT` | Day number in the retail week: 1 Sunday to 7 Saturday |
| 4 | `day_name` | `STRING` | English day name, for example Monday |
| 5 | `is_weekend` | `BOOLEAN` | True on Saturday and Sunday |
| 6 | `week_start_date` | `DATE` | Sunday that starts the retail week of the date |
| 7 | `month_start_date` | `DATE` | First day of the calendar month |
| 8 | `fiscal_year` | `INT` | Fiscal year, FY N starts on the Sunday closest to February 1 of calendar year N |
| 9 | `fiscal_quarter` | `INT` | Fiscal quarter 1 to 4, three fiscal periods each |
| 10 | `fiscal_period` | `INT` | Fiscal period 1 to 12 in a 4-5-4 week pattern, period 12 has 5 weeks in 53 week years |
| 11 | `fiscal_week` | `INT` | Week of the fiscal year, 1 to 52 or 53 |
| 12 | `fiscal_period_id` | `STRING` | Fiscal period label FY + year + P + 2 digit period, for example FY2023P12 |
| 13 | `fiscal_period_start_date` | `DATE` | First day (a Sunday) of the fiscal period |
| 14 | `fiscal_period_end_date` | `DATE` | Last day (a Saturday) of the fiscal period |
| 15 | `is_fiscal_period_end` | `BOOLEAN` | True on the last day of a fiscal period, gates the period end jobs |
| 16 | `holiday_name` | `STRING` | Retail holiday or trading event on the date, null on ordinary days |
| 17 | `is_holiday` | `BOOLEAN` | True when holiday_name is set |
| 18 | `season_cd` | `STRING` | Merchandising season of the date |
| 19 | `same_day_ly_date` | `DATE` | Comparable date last year, calendar_date minus 364 days (same weekday) |
| 20 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.dim_store`

Store dimension (SCD1) built from the ERP store master, one row per store

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `store_analytics.engineering.core.dim_store_builder:DimStoreBuildJob`
- **Read by:** `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/impala_daily_flash_sales.sql`, `sql/marts/mart_customer_360.hql`, `sql/marts/mart_daily_store_sales.hql`, `sql/marts/mart_demand_forecast_accuracy.hql`, `sql/marts/mart_exec_kpi_dashboard.hql`, `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_promo_effectiveness.hql`, `sql/marts/mart_weekly_category_performance.hql`, `sql/views/v_inventory_position_latest.hql`, `sql/views/v_sales_enriched.hql`, `store_analytics.analytics.cohort_analysis:CohortAnalysisJob`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.analytics.return_rate_analysis:ReturnRateAnalysisJob`, `store_analytics.analytics.store_clustering:StoreClusteringJob`, `store_analytics.engineering.core.dim_store_builder:DimStoreBuildJob`, `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`, `store_analytics.engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`, `store_analytics.engineering.staging.stage_sql_driven:StageInventorySnapshotJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`, `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`, `store_analytics.ingestion.inventory_snapshot_ingest:InventorySnapshotIngestJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.reporting.daily_sales_report:DailySalesReportJob`
- **Pipelines:** customer_360, customer_ltv, daily_sales, data_quality, exec_kpi, finance_margin, inventory_replenishment, maintenance, market_basket, promo_pricing, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_sk` | `BIGINT` | Surrogate key of the store, stable for a store_id across reloads |
| 2 | `store_id` | `STRING` | Store id, S + 4 digits, business key (S0900 is the online fulfilment DC) |
| 3 | `store_name` | `STRING` | Store name as maintained in the ERP |
| 4 | `store_format` | `STRING` | Store format: HYPER, SUPER, EXPRESS or ONLINE_DC |
| 5 | `region_cd` | `STRING` | Region code: R01, R02, R03, R04 or ONL |
| 6 | `region_name` | `STRING` | Region name: Harbor, Prairie, Summit, Coastal or Online |
| 7 | `district_cd` | `STRING` | Sales district, DS + 3 digits |
| 8 | `address` | `STRUCT<LINE1:STRING,CITY:STRING,STATE_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Postal address of the store, state_cd is the state or province |
| 9 | `geo` | `STRUCT<LATITUDE:DOUBLE,LONGITUDE:DOUBLE>` | Store coordinates in decimal degrees |
| 10 | `open_date` | `DATE` | Opening date of the store |
| 11 | `close_date` | `DATE` | Closing date of the store, null while open |
| 12 | `sq_footage` | `INT` | Selling area in square feet |
| 13 | `timezone` | `STRING` | Time zone of the store (IANA name) |
| 14 | `currency_cd` | `STRING` | Store currency: USD, or CAD for the Canadian stores of region R04 |
| 15 | `is_active` | `BOOLEAN` | True when the store is open on the load date |
| 16 | `is_comparable` | `BOOLEAN` | True when the store has been open for at least 13 full fiscal periods |
| 17 | `scd_hash` | `STRING` | Hash of the store attributes, used to detect changes on reload |
| 18 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.dim_product`

Product dimension (SCD2) with the merchandise hierarchy, one row per SKU version

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `store_analytics.engineering.core.dim_product_scd2:DimProductScd2Job`
- **Read by:** `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_weekly_category_performance.hql`, `sql/views/v_product_current.hql`, `sql/views/v_sales_enriched.hql`, `store_analytics.engineering.core.dim_product_scd2:DimProductScd2Job`, `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** daily_sales, data_quality, finance_margin, inventory_replenishment, maintenance, promo_pricing, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `BIGINT` | Surrogate key of the product version |
| 2 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits, business key |
| 3 | `upc` | `STRING` | Primary UPC of the item, 12 digits |
| 4 | `product_name` | `STRING` | Item description |
| 5 | `brand` | `STRING` | Brand name, SynthMart Select for private label items |
| 6 | `dept_cd` | `STRING` | Department code D10 to D80 |
| 7 | `dept_name` | `STRING` | Department name |
| 8 | `category_cd` | `STRING` | Category code C + 4 digits |
| 9 | `category_name` | `STRING` | Category name |
| 10 | `subcategory_cd` | `STRING` | Subcategory code S + 6 digits |
| 11 | `subcategory_name` | `STRING` | Subcategory name |
| 12 | `supplier_id` | `STRING` | Primary supplier, SUP + 5 digits |
| 13 | `unit_cost` | `DECIMAL(18,4)` | Landed unit cost in USD valid for this version |
| 14 | `list_price` | `DECIMAL(18,2)` | Regular chain-wide shelf price in USD valid for this version |
| 15 | `private_label_flag` | `BOOLEAN` | True for SynthMart own brand items |
| 16 | `attributes` | `MAP<STRING,STRING>` | Item attributes (size, colour, flavour, organic) |
| 17 | `scd_hash` | `STRING` | Hash of the tracked attributes of the version |
| 18 | `effective_start_ts` | `TIMESTAMP` | Start of validity of the version |
| 19 | `effective_end_ts` | `TIMESTAMP` | End of validity of the version, 9999-12-31 23:59:59 for the current one |
| 20 | `is_current` | `BOOLEAN` | True for the current version of the SKU |
| 21 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.dim_customer`

Customer dimension (SCD2) from CRM changes, masked contact data, one row per customer version

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `store_analytics.engineering.core.dim_customer_scd2:DimCustomerScd2Job`
- **Read by:** `sql/views/v_customer_current.hql`, `store_analytics.engineering.core.dim_customer_scd2:DimCustomerScd2Job`, `store_analytics.engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.core.web_sessionization:WebSessionizationJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** customer_360, daily_sales, data_quality, web_analytics

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `BIGINT` | Surrogate key of the customer version |
| 2 | `customer_ref` | `STRING` | CRM customer reference, CRM + 8 digits, business key |
| 3 | `loyalty_id` | `STRING` | SynthRewards member id, L + 9 digits, null for contacts without loyalty account |
| 4 | `first_name` | `STRING` | Given name (PII, restricted) |
| 5 | `last_name` | `STRING` | Family name (PII, restricted) |
| 6 | `email_hash` | `STRING` | Salted SHA-256 of the e-mail address |
| 7 | `email_domain` | `STRING` | Domain part of the e-mail address |
| 8 | `phone_hash` | `STRING` | Salted SHA-256 of the normalised phone number |
| 9 | `birth_year` | `INT` | Year of birth, null when unknown |
| 10 | `age_band` | `STRING` | Age band at load time: 18-24, 25-34, 35-44, 45-54, 55-64, 65+ or UNKNOWN (sa_age_band) |
| 11 | `gender_cd` | `STRING` | Self declared gender: F, M, X or U |
| 12 | `address` | `STRUCT<LINE1:STRING,CITY:STRING,REGION_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Home address of the customer version |
| 13 | `enrollment_date` | `DATE` | SynthRewards enrollment date |
| 14 | `loyalty_tier` | `STRING` | Loyalty tier of the version: BASIC, SILVER, GOLD or PLATINUM |
| 15 | `marketing_opt_in` | `BOOLEAN` | Marketing consent of the version |
| 16 | `preferred_store_id` | `STRING` | Home store chosen by the member |
| 17 | `contact_channels` | `ARRAY<STRING>` | Channels the customer can be contacted on (EMAIL, SMS, MAIL) given contact data and consent |
| 18 | `scd_hash` | `STRING` | Hash of the tracked attributes of the version |
| 19 | `effective_start_ts` | `TIMESTAMP` | Start of validity of the version (CRM cdc_ts of the change) |
| 20 | `effective_end_ts` | `TIMESTAMP` | End of validity of the version, 9999-12-31 23:59:59 for the current one |
| 21 | `is_current` | `BOOLEAN` | True for the current version of the customer |
| 22 | `is_deleted` | `BOOLEAN` | True when the customer was deleted in CRM (cdc_op D), version kept for history |
| 23 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.dim_supplier`

Supplier dimension (SCD1) from the ERP supplier master, one row per supplier

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `store_analytics.engineering.core.dim_supplier_builder:DimSupplierBuildJob`
- **Read by:** `sql/marts/mart_margin_summary.hql`, `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.engineering.core.dim_promotion_builder:DimPromotionBuildJob`, `store_analytics.engineering.core.dim_supplier_builder:DimSupplierBuildJob`
- **Pipelines:** finance_margin, inventory_replenishment, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `supplier_sk` | `BIGINT` | Surrogate key of the supplier, stable for a supplier_id |
| 2 | `supplier_id` | `STRING` | Supplier id, SUP + 5 digits, business key |
| 3 | `supplier_name` | `STRING` | Supplier legal name |
| 4 | `country_cd` | `STRING` | ISO alpha-2 country of the supplier |
| 5 | `lead_time_days` | `INT` | Contractual lead time from order to DC receipt in days |
| 6 | `min_order_qty` | `INT` | Minimum order quantity in selling units |
| 7 | `payment_terms` | `STRING` | Payment terms code from the ERP, for example NET30 |
| 8 | `rating` | `DECIMAL(3,2)` | Supplier scorecard rating from 0.00 to 5.00 |
| 9 | `rating_band` | `STRING` | Band derived from rating (business_rules.rating_band) |
| 10 | `active_flag` | `BOOLEAN` | True for suppliers that can receive purchase orders |
| 11 | `extract_ts` | `TIMESTAMP` | Time the JDBC extract read the ERP table |
| 12 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.dim_promotion`

Promotion dimension (SCD1) from the promotion calendar, one row per promotion

- **DDL:** `sql/ddl/core/200_core_dimensions.hql`
- **Written by:** `store_analytics.engineering.core.dim_promotion_builder:DimPromotionBuildJob`
- **Read by:** `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_promo_effectiveness.hql`, `sql/views/v_sales_enriched.hql`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.engineering.core.dim_promotion_builder:DimPromotionBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`
- **Pipelines:** daily_sales, finance_margin, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `promo_sk` | `BIGINT` | Surrogate key of the promotion |
| 2 | `promo_id` | `STRING` | Promotion id, PRM + 6 digits, business key |
| 3 | `promo_name` | `STRING` | Marketing name of the promotion |
| 4 | `promo_type` | `STRING` | Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER |
| 5 | `discount_value` | `DECIMAL(18,4)` | Mechanic parameter: percent, amount or loyalty multiplier depending on promo_type |
| 6 | `start_date` | `DATE` | First day of the promotion |
| 7 | `end_date` | `DATE` | Last day of the promotion (inclusive) |
| 8 | `duration_days` | `INT` | Length of the promotion in days, end_date - start_date + 1 |
| 9 | `channels` | `ARRAY<STRING>` | Channels the promotion runs in: STORE, WEB, APP |
| 10 | `eligible_sku_count` | `INT` | Number of SKUs covered by the promotion |
| 11 | `eligible_store_count` | `INT` | Number of stores covered, all active stores for chain-wide promotions |
| 12 | `is_chain_wide` | `BOOLEAN` | True when the promotion runs in every store |
| 13 | `funding_supplier_id` | `STRING` | Supplier co-funding the promotion, null when funded by SynthMart |
| 14 | `budget_amt` | `DECIMAL(18,2)` | Planned markdown budget in USD |
| 15 | `terms` | `MAP<STRING,STRING>` | Additional terms, keys depend on promo_type |
| 16 | `load_ts` | `TIMESTAMP` | Time the row was written |

## `synth_core.fact_sales_line`

Sales line fact across store, web and app channels with discounts, tax, cost, margin and USD amounts

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`
- **Read by:** `sql/maintenance/compact_small_files.hql`, `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/mart_demand_forecast_accuracy.hql`, `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_promo_effectiveness.hql`, `sql/views/v_sales_enriched.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.analytics.return_rate_analysis:ReturnRateAnalysisJob`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.features.basket_affinity:BasketAffinityJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.features.price_elasticity:PriceElasticityJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, daily_sales, data_quality, exec_kpi, finance_margin, inventory_replenishment, maintenance, market_basket, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sales_line_id` | `STRING` | Unique id of the sales line, derived from channel, txn_id and line_nbr |
| 2 | `txn_id` | `STRING` | POS transaction id, or the webstore order number for WEB and APP lines |
| 3 | `line_nbr` | `INT` | Line number within the transaction, item position for webstore orders |
| 4 | `channel` | `STRING` | Sales channel: STORE, WEB or APP |
| 5 | `store_sk` | `BIGINT` | Surrogate key of the selling or fulfilling store |
| 6 | `store_id` | `STRING` | Selling store, or fulfilling store or DC for online orders |
| 7 | `product_sk` | `BIGINT` | Surrogate key of the product version valid at sale_ts |
| 8 | `sku_id` | `STRING` | Item SKU |
| 9 | `customer_sk` | `BIGINT` | Surrogate key of the customer version valid at sale_ts, -1 for anonymous sales |
| 10 | `loyalty_id` | `STRING` | SynthRewards member id of the sale, null for anonymous sales |
| 11 | `date_sk` | `INT` | Date key yyyymmdd of the business date |
| 12 | `sale_ts` | `TIMESTAMP` | Receipt close time for STORE, order placement time for WEB and APP |
| 13 | `qty` | `INT` | Units sold, negative on return lines |
| 14 | `unit_price` | `DECIMAL(18,2)` | Unit price at time of sale, transaction currency |
| 15 | `gross_amt` | `DECIMAL(18,2)` | qty x unit_price, transaction currency |
| 16 | `line_discount_amt` | `DECIMAL(18,2)` | Discount applied on the line (register or item promotion), transaction currency |
| 17 | `allocated_txn_discount_amt` | `DECIMAL(18,2)` | Share of the transaction level discount, pro rata to gross_amt, rounding remainder on the largest line |
| 18 | `net_amt` | `DECIMAL(18,2)` | gross_amt - line_discount_amt - allocated_txn_discount_amt, transaction currency |
| 19 | `tax_amt` | `DECIMAL(18,2)` | Sales tax of the line by tax code and region, transaction currency |
| 20 | `unit_cost` | `DECIMAL(18,4)` | Landed unit cost in USD from the product version |
| 21 | `cost_amt` | `DECIMAL(18,2)` | Cost of goods sold of the line, qty x unit_cost |
| 22 | `margin_amt` | `DECIMAL(18,2)` | Gross margin of the line, net minus cost |
| 23 | `promo_id` | `STRING` | Promotion applied to the line, null when none |
| 24 | `promo_sk` | `BIGINT` | Surrogate key of promo_id in dim_promotion |
| 25 | `currency_cd` | `STRING` | Transaction currency: USD or CAD |
| 26 | `fx_rate_to_usd` | `DECIMAL(18,8)` | Rate from currency_cd to USD on the business date, 1 for USD |
| 27 | `net_amt_usd` | `DECIMAL(18,2)` | net_amt converted to USD with fx_rate_to_usd |
| 28 | `is_return` | `BOOLEAN` | True for return lines |
| 29 | `is_late_arrival` | `BOOLEAN` | True when the line arrived after its business date had been built |
| 30 | `source_system` | `STRING` | Source of the line: POS_STORELINE, ECOM_WEBSTORE or ECOM_APP |
| 31 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `sale_dt` | `STRING` | Business date of the sale (YYYY-MM-DD): StoreLine business date, UTC order date online (partition column) |

## `synth_core.fact_sales_txn`

Sales transaction fact (receipt or order header), aggregated from the sales lines

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`
- **Read by:** `sql/marts/mart_daily_store_sales.hql`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.features.basket_affinity:BasketAffinityJob`, `store_analytics.features.customer_ltv_history:CustomerLtvHistoryJob`, `store_analytics.features.customer_rfm:CustomerRfmJob`, `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`, `store_analytics.scoring.champion_challenger:ChampionChallengerJob`
- **Pipelines:** customer_360, customer_ltv, daily_sales, data_quality, exec_kpi, maintenance, market_basket

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `txn_id` | `STRING` | POS transaction id or webstore order number |
| 2 | `channel` | `STRING` | Sales channel: STORE, WEB or APP |
| 3 | `store_sk` | `BIGINT` | Surrogate key of the selling or fulfilling store |
| 4 | `store_id` | `STRING` | Selling store, or fulfilling store or DC for online orders |
| 5 | `customer_sk` | `BIGINT` | Surrogate key of the customer version, -1 for anonymous transactions |
| 6 | `loyalty_id` | `STRING` | SynthRewards member id, null for anonymous transactions |
| 7 | `date_sk` | `INT` | Date key yyyymmdd of the business date |
| 8 | `sale_ts` | `TIMESTAMP` | Receipt close time or order placement time |
| 9 | `line_count` | `INT` | Number of lines of the transaction |
| 10 | `unit_count` | `INT` | Net units of the transaction (returns negative) |
| 11 | `gross_amt` | `DECIMAL(18,2)` | Sum of line gross_amt, transaction currency |
| 12 | `discount_amt` | `DECIMAL(18,2)` | Line plus transaction level discounts, transaction currency |
| 13 | `net_amt` | `DECIMAL(18,2)` | Sum of line net_amt, transaction currency |
| 14 | `tax_amt` | `DECIMAL(18,2)` | Sum of line tax_amt, transaction currency |
| 15 | `cost_amt` | `DECIMAL(18,2)` | Sum of line cost_amt |
| 16 | `margin_amt` | `DECIMAL(18,2)` | Sum of line margin_amt |
| 17 | `net_amt_usd` | `DECIMAL(18,2)` | Sum of line net_amt_usd |
| 18 | `tender_type` | `STRING` | Main tender of a POS receipt or payment method of an order |
| 19 | `has_promo` | `BOOLEAN` | True when at least one line carries a promotion |
| 20 | `distinct_category_cnt` | `INT` | Number of distinct product categories in the basket |
| 21 | `is_return_txn` | `BOOLEAN` | True when the transaction is a return (all lines negative) |
| 22 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `sale_dt` | `STRING` | Business date of the transaction (YYYY-MM-DD) (partition column) |

## `synth_core.fact_returns`

Customer returns fact matched to the original sale, with reason groups and fraud flag

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`
- **Read by:** `sql/marts/mart_daily_store_sales.hql`, `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_weekly_category_performance.hql`, `store_analytics.analytics.return_rate_analysis:ReturnRateAnalysisJob`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, daily_sales, data_quality, exec_kpi, finance_margin, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `return_id` | `STRING` | Return id, RTN + 9 digits |
| 2 | `original_txn_id` | `STRING` | Transaction or order of the matched original sale, null when not matched |
| 3 | `original_sale_dt` | `STRING` | Business date (YYYY-MM-DD) of the matched original sale, null when not matched |
| 4 | `channel` | `STRING` | Channel of the original sale: STORE, WEB or APP |
| 5 | `store_sk` | `BIGINT` | Surrogate key of the store that accepted the return |
| 6 | `store_id` | `STRING` | Store that accepted the return |
| 7 | `product_sk` | `BIGINT` | Surrogate key of the product version valid at the return |
| 8 | `sku_id` | `STRING` | Returned item SKU |
| 9 | `customer_sk` | `BIGINT` | Surrogate key of the customer of the original sale, -1 when unknown |
| 10 | `loyalty_id` | `STRING` | SynthRewards member id of the original sale |
| 11 | `return_qty` | `INT` | Units returned, positive |
| 12 | `refund_amt` | `DECIMAL(18,2)` | Refund paid in store currency |
| 13 | `refund_amt_usd` | `DECIMAL(18,2)` | Refund converted to USD on the return date |
| 14 | `return_reason_cd` | `STRING` | Return reason code |
| 15 | `return_reason_group` | `STRING` | Reason group: QUALITY, FIT, FULFILLMENT, PREFERENCE, POLICY or OTHER |
| 16 | `condition_cd` | `STRING` | Item condition at return: NEW, OPENED or DAMAGED |
| 17 | `restock_flag` | `BOOLEAN` | True when the item went back to sellable stock |
| 18 | `days_since_purchase` | `INT` | Days between the original sale and the return, null when not matched |
| 19 | `is_fraud_suspect` | `BOOLEAN` | True when the return matches a fraud pattern (no receipt high value, serial returner) |
| 20 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `return_dt` | `STRING` | Date of the return (YYYY-MM-DD) (partition column) |

## `synth_core.fact_inventory_daily`

Daily inventory position fact per location and SKU with availability, value and days of supply

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`
- **Read by:** `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_weekly_category_performance.hql`, `sql/views/v_inventory_position_latest.hql`, `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`, `store_analytics.features.store_performance_features:StorePerformanceFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** daily_sales, data_quality, exec_kpi, finance_margin, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_sk` | `BIGINT` | Surrogate key of the store, -1 for DC locations |
| 2 | `store_id` | `STRING` | Location id: store S + 4 digits or DC01 to DC04 |
| 3 | `product_sk` | `BIGINT` | Surrogate key of the product version valid on the snapshot date |
| 4 | `sku_id` | `STRING` | Item SKU |
| 5 | `on_hand_qty` | `INT` | Units physically on hand |
| 6 | `on_order_qty` | `INT` | Units on open purchase orders not yet shipped |
| 7 | `in_transit_qty` | `INT` | Units shipped to the location and not yet received |
| 8 | `reserved_qty` | `INT` | Units reserved for online orders and transfers |
| 9 | `available_qty` | `INT` | Sellable units: on_hand_qty - reserved_qty, never below 0 |
| 10 | `safety_stock_qty` | `INT` | Safety stock target of the location and SKU |
| 11 | `is_stockout` | `BOOLEAN` | True when available_qty is 0 |
| 12 | `is_below_safety` | `BOOLEAN` | True when available_qty is below safety_stock_qty |
| 13 | `inventory_value_cost` | `DECIMAL(18,2)` | on_hand_qty valued at the unit cost of the product version, USD |
| 14 | `avg_daily_units_28d` | `DECIMAL(12,4)` | Average units sold per day over the trailing 28 days |
| 15 | `days_of_supply` | `DECIMAL(10,2)` | available_qty / avg_daily_units_28d, null when nothing sold in 28 days |
| 16 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `snapshot_dt` | `STRING` | WMS business date of the snapshot (YYYY-MM-DD) (partition column) |

## `synth_core.fact_loyalty_ledger`

SynthRewards points ledger with running balance per member

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob`
- **Read by:** `store_analytics.engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `event_id` | `STRING` | Loyalty platform event id |
| 2 | `customer_sk` | `BIGINT` | Surrogate key of the customer version valid at event_ts, -1 when unknown |
| 3 | `loyalty_id` | `STRING` | SynthRewards member id |
| 4 | `event_type` | `STRING` | Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE |
| 5 | `points` | `BIGINT` | Signed points movement |
| 6 | `running_points_balance` | `BIGINT` | Points balance of the member after this event |
| 7 | `txn_id` | `STRING` | Triggering POS transaction or webstore order, null for batch events |
| 8 | `store_sk` | `BIGINT` | Surrogate key of the store of the triggering transaction |
| 9 | `channel` | `STRING` | Channel of the triggering transaction: STORE, WEB or APP |
| 10 | `reason_cd` | `STRING` | Reason code of ADJUST and EXPIRE events |
| 11 | `tier_before` | `STRING` | Loyalty tier before a TIER_CHANGE event |
| 12 | `tier_after` | `STRING` | Loyalty tier after a TIER_CHANGE event |
| 13 | `event_ts` | `TIMESTAMP` | Event time (UTC) |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `event_dt` | `STRING` | Event date (YYYY-MM-DD) of event_ts in UTC (partition column) |

## `synth_core.fact_web_sessions`

Website and app sessions with funnel counters, traffic source and attributed order

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.core.web_sessionization:WebSessionizationJob`
- **Read by:** `store_analytics.analytics.attribution_model:AttributionModelJob`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** customer_360, data_quality, maintenance, web_analytics

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `session_id` | `STRING` | Session id, derived from anonymous_id and session start |
| 2 | `anonymous_id` | `STRING` | First-party cookie or app install id of the session |
| 3 | `loyalty_id` | `STRING` | Member id when the visitor logged in during the session or was stitched later |
| 4 | `customer_sk` | `BIGINT` | Surrogate key of the customer when loyalty_id is known, -1 otherwise |
| 5 | `session_start_ts` | `TIMESTAMP` | Time of the first event of the session (UTC) |
| 6 | `session_end_ts` | `TIMESTAMP` | Time of the last event of the session (UTC) |
| 7 | `duration_sec` | `INT` | Seconds between the first and the last event |
| 8 | `event_count` | `INT` | Number of events in the session |
| 9 | `page_views` | `INT` | Number of page_view events |
| 10 | `product_views` | `INT` | Number of product_view events |
| 11 | `searches` | `INT` | Number of search events |
| 12 | `add_to_cart_cnt` | `INT` | Number of add_to_cart events |
| 13 | `checkout_start_flag` | `BOOLEAN` | True when the session reached checkout |
| 14 | `purchase_flag` | `BOOLEAN` | True when the session contains a purchase event |
| 15 | `order_id` | `STRING` | Webstore order placed in the session, null otherwise |
| 16 | `order_net_amt` | `DECIMAL(18,2)` | Net amount of the order placed in the session |
| 17 | `entry_page_type` | `STRING` | Page type of the first page view |
| 18 | `exit_page_type` | `STRING` | Page type of the last page view |
| 19 | `referrer_domain` | `STRING` | Referrer domain of the first event, null for direct traffic |
| 20 | `traffic_source` | `STRING` | Traffic source class derived from referrer and campaign properties (direct, search, social, email, referral) |
| 21 | `device_type` | `STRING` | Device class: desktop, mobile, tablet or bot |
| 22 | `geo_country_cd` | `STRING` | Country of the first event |
| 23 | `viewed_skus` | `ARRAY<STRING>` | Distinct SKUs viewed in the session in first view order |
| 24 | `event_type_counts` | `MAP<STRING,INT>` | Number of events per event_type |
| 25 | `is_bot` | `BOOLEAN` | True for crawler and monitoring sessions |
| 26 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `session_dt` | `STRING` | Date (YYYY-MM-DD, UTC) of session_start_ts (partition column) |

## `synth_core.bridge_price_promo_daily`

Daily SKU x store price and promotion grid, the base of elasticity and promo effectiveness

- **DDL:** `sql/ddl/core/210_core_facts.hql`
- **Written by:** `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`
- **Read by:** `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/mart_promo_effectiveness.hql`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`, `store_analytics.features.price_elasticity:PriceElasticityJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `BIGINT` | Surrogate key of the product version valid on the date |
| 2 | `sku_id` | `STRING` | Item SKU |
| 3 | `store_sk` | `BIGINT` | Surrogate key of the store |
| 4 | `store_id` | `STRING` | Store id |
| 5 | `regular_price` | `DECIMAL(18,2)` | Regular shelf price on the date, store currency |
| 6 | `effective_price` | `DECIMAL(18,2)` | Lowest price on the date after markdown, clearance and the best promotion |
| 7 | `price_type` | `STRING` | Price type in force: REGULAR, MARKDOWN or CLEARANCE |
| 8 | `active_promo_ids` | `ARRAY<STRING>` | Promotions active for the SKU and store on the date |
| 9 | `best_promo_id` | `STRING` | Promotion giving the largest discount, null when none |
| 10 | `best_promo_discount_pct` | `DECIMAL(7,4)` | Discount of the best promotion as a fraction of regular_price |
| 11 | `is_on_promo` | `BOOLEAN` | True when at least one promotion is active |
| 12 | `is_clearance` | `BOOLEAN` | True when price_type is CLEARANCE |
| 13 | `price_change_flag` | `BOOLEAN` | True when effective_price differs from the previous day |
| 14 | `days_since_price_change` | `INT` | Days since effective_price last changed |
| 15 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `calendar_dt` | `STRING` | Calendar date (YYYY-MM-DD) (partition column) |

## `synth_core.v_customer_current`

Current and not deleted customer versions from dim_customer, one row per customer

- **DDL:** `sql/views/v_customer_current.hql`
- **Built on:** `synth_core.dim_customer`
- **Written by:** —
- **Read by:** `sql/marts/mart_customer_360.hql`, `store_analytics.analytics.cohort_analysis:CohortAnalysisJob`, `store_analytics.analytics.customer_360_builder:Customer360BuildJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.features.customer_ltv_history:CustomerLtvHistoryJob`, `store_analytics.features.customer_rfm:CustomerRfmJob`, `store_analytics.scoring.churn_scoring:ChurnScoringJob`, `store_analytics.scoring.legacy_mllib_scoring:LegacyMllibPropensityJob`, `store_analytics.scoring.propensity_scoring:PropensityScoringJob`, `store_analytics.scoring.score_publisher:ScorePublishJob`
- **Pipelines:** customer_360, customer_ltv

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_sk` | `—` | Surrogate key of the current customer version |
| 2 | `customer_ref` | `—` | CRM customer reference, business key |
| 3 | `loyalty_id` | `—` | SynthRewards member id |
| 4 | `first_name` | `—` | Given name (PII, restricted) |
| 5 | `last_name` | `—` | Family name (PII, restricted) |
| 6 | `email_hash` | `—` | Salted SHA-256 of the e-mail address |
| 7 | `email_domain` | `—` | Domain part of the e-mail address |
| 8 | `phone_hash` | `—` | Salted SHA-256 of the normalised phone number |
| 9 | `birth_year` | `—` | Year of birth, null when unknown |
| 10 | `age_band` | `—` | Age band: 18-24 to 65+ or UNKNOWN |
| 11 | `gender_cd` | `—` | Self declared gender: F, M, X or U |
| 12 | `address` | `—` | Home address of the current version |
| 13 | `enrollment_date` | `—` | SynthRewards enrollment date |
| 14 | `loyalty_tier` | `—` | Current loyalty tier |
| 15 | `marketing_opt_in` | `—` | Current marketing consent |
| 16 | `preferred_store_id` | `—` | Home store chosen by the member |
| 17 | `contact_channels` | `—` | Channels the customer can be contacted on |
| 18 | `scd_hash` | `—` | Hash of the tracked attributes |
| 19 | `effective_start_ts` | `—` | Start of validity of the current version |
| 20 | `effective_end_ts` | `—` | End of validity, 9999-12-31 23:59:59 |
| 21 | `is_current` | `—` | Always true in this view |
| 22 | `is_deleted` | `—` | Always false in this view |
| 23 | `load_ts` | `—` | Time the dimension row was written |

## `synth_core.v_inventory_position_latest`

Latest inventory snapshot per store and SKU with current product hierarchy and store attributes

- **DDL:** `sql/views/v_inventory_position_latest.hql`
- **Built on:** `synth_core.dim_store`, `synth_core.fact_inventory_daily`, `synth_core.v_product_current`
- **Written by:** —
- **Read by:** `sql/marts/impala_inventory_exceptions.sql`, `store_analytics.reporting.inventory_exception_report:InventoryExceptionReportJob`
- **Pipelines:** inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_sk` | `—` | Surrogate key of the store |
| 2 | `store_id` | `—` | Store id |
| 3 | `product_sk` | `—` | Surrogate key of the product version of the snapshot |
| 4 | `sku_id` | `—` | Item SKU |
| 5 | `on_hand_qty` | `—` | Units physically on hand |
| 6 | `on_order_qty` | `—` | Units on open purchase orders |
| 7 | `in_transit_qty` | `—` | Units shipped to the store and not yet received |
| 8 | `reserved_qty` | `—` | Units reserved for online orders and transfers |
| 9 | `available_qty` | `—` | Sellable units |
| 10 | `safety_stock_qty` | `—` | Safety stock target |
| 11 | `is_stockout` | `—` | True when nothing is available |
| 12 | `is_below_safety` | `—` | True when available stock is below the safety stock |
| 13 | `inventory_value_cost` | `—` | Stock on hand valued at cost, USD |
| 14 | `avg_daily_units_28d` | `—` | Average units sold per day over the trailing 28 days |
| 15 | `days_of_supply` | `—` | Days the available stock lasts at the trailing sales rate |
| 16 | `load_ts` | `—` | Time the fact row was written |
| 17 | `snapshot_dt` | `—` | Snapshot date (YYYY-MM-DD), the latest loaded |
| 18 | `product_name` | `—` | Current item description |
| 19 | `brand` | `—` | Current brand name |
| 20 | `dept_cd` | `—` | Current department code |
| 21 | `dept_name` | `—` | Current department name |
| 22 | `category_cd` | `—` | Current category code |
| 23 | `category_name` | `—` | Current category name |
| 24 | `subcategory_cd` | `—` | Current subcategory code |
| 25 | `supplier_id` | `—` | Current primary supplier |
| 26 | `unit_cost` | `—` | Current landed unit cost in USD |
| 27 | `list_price` | `—` | Current regular shelf price in USD |
| 28 | `store_name` | `—` | Store name |
| 29 | `store_format` | `—` | Store format |
| 30 | `region_cd` | `—` | Region code of the store |
| 31 | `region_name` | `—` | Region name of the store |
| 32 | `district_cd` | `—` | Sales district of the store |
| 33 | `is_active` | `—` | True when the store is open |

## `synth_core.v_product_current`

Current version of every product from dim_product, one row per SKU

- **DDL:** `sql/views/v_product_current.hql`
- **Built on:** `synth_core.dim_product`
- **Written by:** —
- **Read by:** `sql/marts/heavy_basket_affinity_history.hql`, `sql/marts/heavy_price_elasticity_backfill.hql`, `sql/marts/mart_demand_forecast_accuracy.hql`, `sql/marts/mart_market_basket_recommendations.hql`, `sql/marts/mart_promo_effectiveness.hql`, `sql/views/v_inventory_position_latest.hql`, `store_analytics.analytics.exec_kpi_builder:ExecKpiBuildJob`, `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.analytics.market_basket_mart:MarketBasketMartJob`, `store_analytics.analytics.promo_effectiveness:PromoEffectivenessJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.analytics.return_rate_analysis:ReturnRateAnalysisJob`, `store_analytics.features.basket_affinity:BasketAffinityJob`, `store_analytics.features.customer_behavior:CustomerBehaviorFeaturesJob`, `store_analytics.features.price_elasticity:PriceElasticityJob`, `store_analytics.features.product_demand_features:ProductDemandFeaturesJob`
- **Pipelines:** customer_360, exec_kpi, finance_margin, inventory_replenishment, maintenance, market_basket, promo_pricing, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `product_sk` | `—` | Surrogate key of the current product version |
| 2 | `sku_id` | `—` | Item SKU, business key |
| 3 | `upc` | `—` | Primary UPC, 12 digits |
| 4 | `product_name` | `—` | Current item description |
| 5 | `brand` | `—` | Current brand name |
| 6 | `dept_cd` | `—` | Current department code |
| 7 | `dept_name` | `—` | Current department name |
| 8 | `category_cd` | `—` | Current category code |
| 9 | `category_name` | `—` | Current category name |
| 10 | `subcategory_cd` | `—` | Current subcategory code |
| 11 | `subcategory_name` | `—` | Current subcategory name |
| 12 | `supplier_id` | `—` | Current primary supplier |
| 13 | `unit_cost` | `—` | Current landed unit cost in USD |
| 14 | `list_price` | `—` | Current regular chain-wide shelf price in USD |
| 15 | `private_label_flag` | `—` | True for SynthMart own brand items |
| 16 | `attributes` | `—` | Current item attributes |
| 17 | `scd_hash` | `—` | Hash of the tracked attributes |
| 18 | `effective_start_ts` | `—` | Start of validity of the current version |
| 19 | `effective_end_ts` | `—` | End of validity, 9999-12-31 23:59:59 |
| 20 | `is_current` | `—` | Always true in this view |
| 21 | `load_ts` | `—` | Time the dimension row was written |

## `synth_core.v_sales_enriched`

Sales lines with product hierarchy at sale time, store attributes, fiscal calendar and promotion mechanic

- **DDL:** `sql/views/v_sales_enriched.hql`
- **Built on:** `synth_core.dim_date`, `synth_core.dim_product`, `synth_core.dim_promotion`, `synth_core.dim_store`, `synth_core.fact_sales_line`
- **Written by:** —
- **Read by:** `sql/marts/mart_margin_summary.hql`, `sql/marts/mart_weekly_category_performance.hql`, `store_analytics.analytics.margin_analysis:MarginAnalysisJob`
- **Pipelines:** daily_sales, finance_margin

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sales_line_id` | `—` | Unique id of the sales line |
| 2 | `txn_id` | `—` | POS transaction id or webstore order number |
| 3 | `line_nbr` | `—` | Line number within the transaction |
| 4 | `channel` | `—` | Sales channel: STORE, WEB or APP |
| 5 | `store_sk` | `—` | Surrogate key of the selling or fulfilling store |
| 6 | `store_id` | `—` | Selling store, or fulfilling store or DC for online orders |
| 7 | `product_sk` | `—` | Surrogate key of the product version valid at sale time |
| 8 | `sku_id` | `—` | Item SKU |
| 9 | `customer_sk` | `—` | Surrogate key of the customer version, -1 for anonymous sales |
| 10 | `loyalty_id` | `—` | SynthRewards member id, null for anonymous sales |
| 11 | `date_sk` | `—` | Date key yyyymmdd of the business date |
| 12 | `sale_ts` | `—` | Receipt close time or order placement time |
| 13 | `qty` | `—` | Units sold, negative on return lines |
| 14 | `unit_price` | `—` | Unit price at time of sale, transaction currency |
| 15 | `gross_amt` | `—` | qty x unit_price, transaction currency |
| 16 | `line_discount_amt` | `—` | Discount applied on the line, transaction currency |
| 17 | `allocated_txn_discount_amt` | `—` | Share of the transaction level discount, transaction currency |
| 18 | `net_amt` | `—` | Net amount after all discounts, transaction currency |
| 19 | `tax_amt` | `—` | Sales tax of the line, transaction currency |
| 20 | `unit_cost` | `—` | Landed unit cost in USD |
| 21 | `cost_amt` | `—` | Cost of goods sold of the line |
| 22 | `margin_amt` | `—` | Gross margin of the line |
| 23 | `promo_id` | `—` | Promotion applied to the line, null when none |
| 24 | `promo_sk` | `—` | Surrogate key of the promotion |
| 25 | `currency_cd` | `—` | Transaction currency: USD or CAD |
| 26 | `fx_rate_to_usd` | `—` | Rate from currency_cd to USD on the business date |
| 27 | `net_amt_usd` | `—` | net_amt converted to USD |
| 28 | `is_return` | `—` | True for return lines |
| 29 | `is_late_arrival` | `—` | True when the line arrived after its business date had been built |
| 30 | `source_system` | `—` | Source of the line: POS_STORELINE, ECOM_WEBSTORE or ECOM_APP |
| 31 | `load_ts` | `—` | Time the fact row was written |
| 32 | `sale_dt` | `—` | Business date of the sale (YYYY-MM-DD), partition of the fact |
| 33 | `product_name` | `—` | Item description of the product version |
| 34 | `brand` | `—` | Brand name of the product version |
| 35 | `dept_cd` | `—` | Department code valid at sale time |
| 36 | `dept_name` | `—` | Department name valid at sale time |
| 37 | `category_cd` | `—` | Category code valid at sale time |
| 38 | `category_name` | `—` | Category name valid at sale time |
| 39 | `subcategory_cd` | `—` | Subcategory code valid at sale time |
| 40 | `subcategory_name` | `—` | Subcategory name valid at sale time |
| 41 | `private_label_flag` | `—` | True for SynthMart own brand items |
| 42 | `store_name` | `—` | Store name |
| 43 | `store_format` | `—` | Store format: HYPER, SUPER, EXPRESS or ONLINE_DC |
| 44 | `region_cd` | `—` | Region code of the store |
| 45 | `region_name` | `—` | Region name of the store |
| 46 | `district_cd` | `—` | Sales district of the store |
| 47 | `is_comparable` | `—` | True when the store is comparable today (not as of the sale) |
| 48 | `fiscal_year` | `—` | Fiscal year of the business date |
| 49 | `fiscal_period` | `—` | Fiscal period 1 to 12 of the business date |
| 50 | `fiscal_week` | `—` | Fiscal week of the business date |
| 51 | `fiscal_period_id` | `—` | Fiscal period label, for example FY2023P12 |
| 52 | `week_start_date` | `—` | Sunday that starts the retail week |
| 53 | `is_holiday` | `—` | True when the business date is a retail holiday |
| 54 | `promo_type` | `—` | Mechanic of the promotion, null when the line carries none |

