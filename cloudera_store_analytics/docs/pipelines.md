# Pipelines

Owner: Retail Data Engineering · Related: [architecture.md](architecture.md), [data_model.md](data_model.md),
[oozie_scheduling.md](oozie_scheduling.md), [heavy_workloads.md](heavy_workloads.md).

Every job class declares exactly one `pipeline` (see `PIPELINES` in
`src/store_analytics/common/constants.py`). This page walks through the eleven business chains step by
step: which runner step, job class, SQL file and Oozie action is involved and which tables are read
and written. The housekeeping `maintenance` pipeline is described at the end.

Conventions used below:

* **Step** = registry name used with `--step` (`src/store_analytics/jobs/step_registry.py`), shown as
  `group.step`.
* **Job** = `job_name` as written to `synth_audit.job_run_log`.
* Module paths are relative to `src/store_analytics/`; SQL paths relative to `sql/`.
* "Oozie" names the workflow and action that runs the step in production.
* The standard run date is the previous business day; examples use 2024-01-15.

Interface agreements with the source teams (file naming, control files, delimiters, SLA hour,
minimum volume, maximum reject percentage) are configured per feed in `config/feeds.yaml`;
`ingestion/feed_registry.py` carries the defaults.

---

## Common ingestion pattern

All file feeds go through `ingestion/base_ingest.py` (`BaseFileIngestJob`):

1. list `/data/synthmart/landing/<feed>/<yyyymmdd>/` (clickstream: the requested hours);
2. validate the drop with `ingestion/file_landing_validator.py` - file name pattern, control file
   `FEED_CODE|BUSINESS_DATE|RECORD_COUNT|MD5|GENERATED_TS` for the feeds that ship one (POS headers,
   POS lines, CRM CDC), record count and MD5 over the data files in name order;
3. read the files with the feed-specific reader (`read_landing`), run the `validate_records` hook and
   split off rejects into `/data/synthmart/reject/<feed>/<yyyymmdd>/`; the job fails when rejects exceed
   `max_reject_pct`;
4. move the accepted files into the raw partition directory and register the partition
   (`common/hive_utils.py`);
5. archive the originals to `/data/synthmart/archive/<feed>/<yyyymmdd>/`;
6. write `/data/synthmart/control/<feed>/<yyyymmdd>/_INGEST_STATS.json` (`records_read`,
   `records_loaded`, `records_rejected`, `control_record_count`, `md5_verified`, `files`, ...).

In Oozie each feed is a shell action calling `scripts/run_ingestion.sh <feed> <date>`, which first
runs `scripts/validate_landing_files.py` (fails in seconds with exit code 10 when a drop is
incomplete; Oozie retries the action) and then submits `run_ingestion.py --feed <feed>`.

Staging jobs derive from `engineering/staging/stage_base.py` (`StageJob`, `SqlStageJob`): apply typed
schemas from `common/schema_registry.py`, run reject rules, de-duplicate, and record reconciliation
metrics. Late records within `business.late_arrival_window_days` (7) are routed to their original
partition by `engineering/late_arriving_handler.py`.

---

## 1. reference_data

Stores, products, calendar and FX rates - the conformed reference data every other chain joins to.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.store_master` | `extract_store_master` - `ingestion/jdbc_extracts.py` `StoreMasterJdbcExtractJob` | `jdbc:erp/dbo.store_master` | `synth_stage.stg_store` | `wf_ingest_daily` / `jdbc_extracts` |
| 2 | `ingestion.fx_rates` | `extract_fx_rates` - `FxRatesJdbcExtractJob` | `jdbc:finance/fin.daily_fx_rates` | `synth_stage.stg_fx_rates` | `wf_ingest_daily` / `jdbc_extracts` |
| 3 | SQL | `staging/stg_fx_rates_backfill.hql` (`start_dt`, `end_dt`) | `stg_fx_rates` | `stg_fx_rates` (`INSERT INTO`, `is_carried_forward=true` for weekends / holidays) | `wf_ingest_daily` / `fx_rates_backfill` |
| 4 | `ingestion.product_catalog` | `ingest_product_catalog` - `ingestion/product_catalog_ingest.py` `ProductCatalogIngestJob` | landing `product_catalog` | `synth_raw.product_catalog_raw` | `wf_ingest_daily` / `ingest_product_catalog` |
| 5 | `staging.product` | `stage_product` - `engineering/staging/stage_product.py` `StageProductJob` | `product_catalog_raw` | `synth_stage.stg_product` (attributes JSON -> MAP) | `wf_stage_core_daily` / `stage_customer_merch` |
| 6 | `core.dim_store` | `build_dim_store` - `engineering/core/dim_store_builder.py` `DimStoreBuildJob` | `stg_store` | `synth_core.dim_store` (SCD1, `is_comparable` per fiscal period) | `wf_stage_core_daily` / `core_dimensions` |
| 7 | `core.dim_product` | `build_dim_product` - `engineering/core/dim_product_scd2.py` `DimProductScd2Job` | `stg_product` | `synth_core.dim_product` (SCD2) | `wf_stage_core_daily` / `core_dimensions` |
| 8 | `core.dim_date` | `build_dim_date` - `engineering/core/dim_date_builder.py` `DimDateBuildJob` | `features/holiday_calendar.py` | `synth_core.dim_date` | on demand (yearly calendar extension) |

Notes:

* `sql/maintenance/rebuild_dim_date.hql` is the older Hive rebuild of `dim_date`, kept as DR path; it
  only knows the 2019 holiday list.
* FX rates arrive on weekdays only; the backfill HQL carries the last rate forward (see
  `hdfs_download/reference/fx_rates_extract_20240115.csv`).
* `scripts/replay_failed_partitions.py` never replays `build_dim_date` automatically.

---

## 2. daily_sales

POS receipts, web/app orders and returns into the sales facts and the daily / weekly sales marts.
CRITICAL SLA: done by 06:30 UTC (`config/sla.yaml`).

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.pos_transactions` | `ingest_pos_transactions` - `ingestion/pos_ingest.py` `PosTransactionsIngestJob` | landing + control `pos_transactions` | `synth_raw.pos_transactions_raw` | `wf_ingest_daily` / `ingest_pos_transactions` |
| 2 | `ingestion.pos_line_items` | `ingest_pos_line_items` - `PosLineItemsIngestJob` (needs the header `_INGEST_STATS.json` of the day) | landing + control `pos_line_items`, `pos_transactions_raw` | `synth_raw.pos_line_items_raw` | `wf_ingest_daily` / `ingest_pos_line_items` (after headers) |
| 3 | `ingestion.ecom_orders` | `ingest_ecom_orders` - `ingestion/ecom_orders_ingest.py` `EcomOrdersIngestJob` (`_corrupt_record` quarantine) | landing `ecom_orders` | `synth_raw.ecom_orders_raw` | `wf_ingest_daily` / `ingest_ecom_orders` |
| 4 | `ingestion.returns` | `ingest_returns` - `ingestion/merch_supply_ingest.py` `ReturnsIngestJob` | landing `returns` | `synth_raw.returns_raw` | `wf_ingest_daily` / `ingest_returns` |
| 5 | SQL | `maintenance/msck_repair_raw.hql` (`ingest_dt`) | - | raw partitions | `wf_ingest_daily` / `msck_repair_raw` |
| 6 | `staging.pos_transactions` | `stage_pos_transactions` - `engineering/staging/stage_pos_transactions.py` `StagePosTransactionsJob` | `pos_transactions_raw` | `synth_stage.stg_pos_transactions` (dedup of register re-sends) | `wf_stage_core_daily` / `stage_sales_digital` |
| 7 | `staging.pos_line_items` | `stage_pos_line_items` - `StagePosLineItemsJob` (line math, UPC normalisation) | `pos_line_items_raw`, `stg_pos_transactions` | `synth_stage.stg_pos_line_items` | `wf_stage_core_daily` / `stage_sales_digital` |
| 8 | `staging.ecom_orders` | `stage_ecom_orders` - `StageEcomOrdersJob` (`normalize_ecom_orders`, SQL `transform()` over items) | `ecom_orders_raw` | `synth_stage.stg_ecom_orders` | `wf_stage_core_daily` / `stage_sales_digital` |
| 9a | `staging.returns` | `stage_returns` - `engineering/staging/stage_returns.py` `StageReturnsJob` | `returns_raw` | `synth_stage.stg_returns` | `wf_stage_core_daily` / `stage_returns_spark` when `useLegacyHiveStaging=false` |
| 9b | SQL | `staging/stg_returns_load.hql` with Hive `TRANSFORM` through `scripts/normalize_return_reason.py` | `returns_raw` | `synth_stage.stg_returns` | `wf_stage_core_daily` / `stage_returns_hive` when `useLegacyHiveStaging=true` (prod default, RDE-1866) |
| 10 | `core.fact_sales` | `build_fact_sales` - `engineering/core/fact_sales_builder.py` `FactSalesBuildJob` | `stg_pos_transactions`, `stg_pos_line_items`, `stg_ecom_orders`, `dim_store`, `dim_product`, `dim_customer`, `dim_promotion`, `dim_date`, `stg_fx_rates` | `synth_core.fact_sales_line`, `synth_core.fact_sales_txn` | `wf_stage_core_daily` / `core_facts` |
| 11 | `core.fact_returns` | `build_fact_returns` - `engineering/core/fact_returns_builder.py` `FactReturnsBuildJob` | `stg_returns`, `fact_sales_txn`, `fact_sales_line`, dims, `stg_fx_rates` | `synth_core.fact_returns` | `wf_stage_core_daily` / `core_facts` |
| 12 | SQL | `marts/mart_daily_store_sales.hql` (`run_dt`, rebuilds the 7 sale days ending `run_dt`) | `fact_sales_txn`, `fact_returns`, `dim_store`, `dim_date` | `synth_mart.daily_store_sales` | `wf_marts_reporting_daily` / `mart_daily_store_sales` |
| 13 | SQL | `marts/mart_weekly_category_performance.hql` (`week_start_dt`) | `v_sales_enriched` and friends | `synth_mart.weekly_category_performance` | `wf_marts_reporting_daily` / `mart_weekly_category` (fiscal week end) |
| 14 | `reports.daily_sales` | `report_daily_sales` - `reporting/daily_sales_report.py` `DailySalesReportJob` (Impala option renders `marts/impala_daily_flash_sales.sql`) | `daily_store_sales`, `v_store_sales_wow`, `dim_store` | `/data/synthmart/exports/daily_sales/<yyyymmdd>/` | `wf_marts_reporting_daily` / `run_reports` |
| 15 | `reports.weekly_category` | `report_weekly_category` - `WeeklyCategoryReportJob` | `weekly_category_performance` | `/data/synthmart/exports/weekly_category/` | `run_reports` (weekly) |

Rules applied in `FactSalesBuildJob`:

* transaction-level discounts are allocated pro rata to `gross_amt`, rounded to cents, remainder to the
  largest line (`allocate_transaction_discounts`, `common/business_rules.py` `allocate_discount`);
* tax per `business.tax_rates` by tax code and region (FOOD / EXEMPT / RX zero, Canada 13 %);
* product and customer surrogate keys resolved **as of the sale timestamp** against the SCD2 versions,
  `-1` when no version matches;
* CAD amounts converted with `engineering/core/currency_conversion.py` (`*_usd` columns);
* late lines (up to 7 days) rewrite their original `sale_dt` partition and carry `is_late_arrival`;
  watermark in `/data/synthmart/control/watermarks/build_fact_sales.json`.

DR paths: `staging/stg_pos_transactions_load.hql` and `staging/stg_pos_line_items_load.hql` load the
same stage tables in Hive (`run_staging.py --legacy-hive`, or `scripts/hive_cli_legacy_runner.sh`
when HiveServer2 is down).

---

## 3. customer_360

CRM changes and loyalty events into the customer dimension, daily customer features, churn and
propensity scores, the customer 360 mart and the CRM publication.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.customer_master` | `ingest_customer_master` - `ingestion/customer_cdc_ingest.py` `CustomerCdcIngestJob` | landing + control `customer_master` | `synth_raw.customer_master_raw` | `wf_ingest_daily` / `ingest_customer_master` |
| 1b | `ingestion.crm_customer_full` | `extract_crm_customer_full` - `CrmCustomerFullExtractJob` (fallback, only when named) | `jdbc:crm/CRM.CUSTOMER_MASTER_V` | raw customer master path | manual |
| 2 | `ingestion.loyalty_events` | `ingest_loyalty_events` - `ingestion/loyalty_events_ingest.py` `LoyaltyEventsIngestJob` (Avro, `.avsc` evolution check) | landing `loyalty_events`, `/apps/synthmart/schemas/loyalty_event.avsc` | `synth_raw.loyalty_events_raw` | `wf_ingest_daily` / `ingest_loyalty_events` |
| 3 | `staging.customer_cdc` | `stage_customer_cdc` - `engineering/staging/stage_customer_cdc.py` `StageCustomerCdcJob` (`mask_and_standardize_customers`, latest change per customer) | `customer_master_raw` | `synth_stage.stg_customer_cdc` | `wf_stage_core_daily` / `stage_customer_merch` |
| 4 | `staging.loyalty_events` | `stage_loyalty_events` - `engineering/staging/stage_loyalty.py` `StageLoyaltyEventsJob` | `loyalty_events_raw` | `synth_stage.stg_loyalty_events` | `stage_customer_merch` |
| 5 | `core.dim_customer` | `build_dim_customer` - `engineering/core/dim_customer_scd2.py` `DimCustomerScd2Job` | `stg_customer_cdc`, `dim_customer` | `synth_core.dim_customer` (SCD2, soft deletes) | `wf_stage_core_daily` / `core_dimensions` |
| 6 | `core.fact_loyalty_ledger` | `build_fact_loyalty_ledger` - `engineering/core/fact_loyalty_ledger_builder.py` `FactLoyaltyLedgerBuildJob` | `stg_loyalty_events`, `dim_customer`, `dim_store` | `synth_core.fact_loyalty_ledger` (running balance) | `core_facts` |
| 7 | `features.customer_rfm` | `feat_customer_rfm` - `features/customer_rfm.py` `CustomerRfmJob` | `fact_sales_txn`, `v_customer_current` | `synth_features.customer_rfm_daily` | `wf_features_scoring_daily` / `features_daily` |
| 8 | `features.customer_behavior` | `feat_customer_behavior` - `features/customer_behavior.py` `CustomerBehaviorFeaturesJob` | `fact_sales_line`, `fact_returns`, `fact_web_sessions`, `fact_loyalty_ledger`, `v_customer_current`, `v_product_current` | `synth_features.customer_behavior_features` | `features_daily` |
| 9 | `scoring.churn` | `score_churn` - `scoring/churn_scoring.py` `ChurnScoringJob` (champion `churn_gbt` 4.2.0, challenger 5.0.0-rc1 in shadow) | `v_customer_features_latest`, `v_customer_current`, `/data/synthmart/models/churn_gbt` | `synth_mart.customer_model_scores` (`model_family=churn`) | `scoring_daily` |
| 10 | `scoring.propensity` | `score_propensity` - `scoring/propensity_scoring.py` `PropensityScoringJob` (`propensity_category` 2.3.1) | same | `customer_model_scores` (`propensity`) | `scoring_daily` |
| 11 | `scoring.propensity_legacy` | `score_propensity_legacy` - `scoring/legacy_mllib_scoring.py` `LegacyMllibPropensityJob` (`propensity_legacy_lr` 1.0.7, MLlib) | same | `customer_model_scores` (`propensity_legacy`) | `scoring_daily` (only when `scoring.legacy_mllib_enabled`) |
| 12 | `scoring.champion_challenger` | `eval_champion_challenger` - `scoring/champion_challenger.py` `ChampionChallengerJob` | `customer_model_scores`, `customer_ltv_history`, `fact_sales_txn` | `/data/synthmart/models/churn_gbt/evaluations/` | `scoring_weekly` |
| 13 | `marts.customer_360` | `mart_customer_360` - `analytics/customer_360_builder.py` `Customer360BuildJob` (segment, next best action, consent filter) | `v_customer_current`, `v_customer_features_latest`, `customer_model_scores`, `dim_store`, CRM contact history | `synth_mart.customer_360`, `/data/synthmart/exports/customer_360_nba/` | `wf_marts_reporting_daily` / `spark_marts` |
| 14 | `scoring.publish_scores` | `publish_scores` - `scoring/score_publisher.py` `ScorePublishJob` | `customer_model_scores`, `v_customer_current` | `jdbc:reporting/crm.customer_scores` | `wf_features_scoring_daily` / `publish_scores` |
| 15 | `reports.jdbc_publish` | `report_jdbc_publish` - `reporting/jdbc_report_publisher.py` `JdbcReportPublisherJob` | `customer_360`, `market_basket_recommendations` | `jdbc:reporting/crm.customer_360_extract`, `jdbc:reporting/ecom.product_recommendations` | `run_reports` |
| 16 | `reports.customer_insights` | `report_customer_insights` - `reporting/customer_insights_report.py` | `customer_360`, `customer_model_scores` | `/data/synthmart/exports/customer_insights/` | `run_reports` (weekly) |

Notes:

* `run_scoring.py` checks the freshness of the feature partitions before scoring and waits up to
  `freshness_wait_minutes`; `publish_scores` only publishes when churn and propensity of the day
  both succeeded (RDE-1734).
* `sql/marts/mart_customer_360.hql` is the Hive backfill path of the same mart (`snapshot_dt`); its
  segment rules are kept aligned with `derive_customer_segment` / `NBA_RULES` by hand.
* Fuzzy customer de-duplication (monthly) uses `engineering/dedup_engine.py`
  `FuzzyCustomerDedupStrategy`, which imports `legacy/rdd_customer_dedup.py` lazily.

---

## 4. customer_ltv

Monthly customer value history and cohort retention.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `features.customer_ltv_history` | `feat_customer_ltv_history` - `features/customer_ltv_history.py` `CustomerLtvHistoryJob` (incremental month) | `fact_sales_txn`, `v_customer_current` | `synth_features.customer_ltv_history` (`snapshot_month`) | `wf_features_scoring_daily` / `features_month_end` |
| 2 | heavy | `customer_ltv_rebuild` - same job, `mode=rebuild`, 60 months in 12-month chunks | `fact_sales_txn` since 2019-02 | `customer_ltv_history` | `wf_heavy_backfill_weekly` / `customer_ltv_rebuild` (first weekend of the month) |
| 3 | `marts.cohort_analysis` | `analysis_cohort_analysis` - `analytics/cohort_analysis.py` `CohortAnalysisJob` | `customer_ltv_history`, `v_customer_current`, `dim_store` | `/data/synthmart/exports/cohort_retention/` | on demand / month end (`run_marts.sh --steps cohort_analysis`) |

`CustomerLtvHistoryJob` with `--param compat_mode=true` recomputes monthly activity and decile cut-offs
through `features/rdd_legacy_features.py` and logs the agreement with the DataFrame path (Finance
signed off the 2020 deciles on the RDD numbers). LTV parameters: 36-month horizon, 10 % annual
discount rate, 90-day churn window (`config/heavy_jobs.yaml` `customer_ltv_rebuild.params`).

---

## 5. inventory_replenishment

WMS snapshots and shipments into the inventory fact, demand features, the weekly demand forecast,
inventory health and the replenishment export.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.inventory_snapshot` | `ingest_inventory_snapshot` - `ingestion/inventory_snapshot_ingest.py` `InventorySnapshotIngestJob` (`parse_fixed_width_line`, 74-char layout) | landing `inventory_snapshot`, `dim_store` | `synth_raw.inventory_snapshot_raw` (`snapshot_dt`) | `wf_ingest_daily` / `ingest_inventory_snapshot` |
| 2 | `ingestion.shipments` | `ingest_shipments` - `ShipmentsIngestJob` | landing `shipments` | `synth_raw.shipments_raw` | `ingest_shipments` |
| 3 | `staging.inventory_snapshot` | `stage_inventory_snapshot` - `engineering/staging/stage_sql_driven.py` `StageInventorySnapshotJob` running `staging/stg_inventory_snapshot_load.hql` (`snapshot_dt`) | `inventory_snapshot_raw`, `dim_store` | `synth_stage.stg_inventory_snapshot` | `stage_customer_merch` |
| 4 | `staging.shipments` | `stage_shipments` - `StageShipmentsJob` running `staging/stg_shipments_load.hql` (`business_dt`, `ingest_dt`) | `shipments_raw` | `synth_stage.stg_shipments` (transit days, late flag) | `stage_customer_merch` |
| 5 | `core.dim_supplier` | `build_dim_supplier` - `engineering/core/dim_supplier_builder.py` `DimSupplierBuildJob` | `jdbc:erp/dbo.supplier_master` | `synth_core.dim_supplier` | `core_dimensions` |
| 6 | `core.fact_inventory` | `build_fact_inventory` - `engineering/core/fact_inventory_builder.py` `FactInventoryBuildJob` | `stg_inventory_snapshot`, `fact_sales_line` (trailing 28 days), `dim_store`, `dim_product` | `synth_core.fact_inventory_daily` (days of supply) | `core_facts` |
| 7 | `features.product_demand` | `feat_product_demand` - `features/product_demand_features.py` `ProductDemandFeaturesJob` | `fact_sales_line`, `bridge_price_promo_daily`, `fact_inventory_daily`, `v_product_current`, `dim_store` | `synth_features.product_demand_features` | `features_weekly` (fiscal week end) |
| 8 | `scoring.demand_forecast` | `score_demand_forecast` - `scoring/demand_forecast_scoring.py` `DemandForecastScoringJob` (grouped-map pandas UDF around `forecast_group`, `demand_gbt` 3.1.0, 8 weeks) | `product_demand_features`, `price_elasticity_features`, `dim_date` | `synth_mart.demand_forecast` | `scoring_weekly` (Saturday unless `force`) |
| 9 | `marts.inventory_health` | `mart_inventory_health` - `analytics/inventory_health.py` `InventoryHealthJob` | `fact_inventory_daily`, `demand_forecast`, `product_demand_features`, `v_product_current`, `dim_supplier`, `stg_shipments` | `synth_mart.inventory_health` | `spark_marts` |
| 10 | `marts.replenishment` | `analysis_replenishment` - `analytics/replenishment_analysis.py` `ReplenishmentAnalysisJob` (reorder point, EOQ, ABC/XYZ, supplier scorecard) | `inventory_health`, `demand_forecast`, `fact_sales_line`, `stg_shipments`, `dim_supplier`, `v_product_current` | `/data/synthmart/exports/replenishment_analysis/` | on demand |
| 11 | `reports.inventory_exceptions` | `report_inventory_exceptions` - `reporting/inventory_exception_report.py` | `inventory_health`, `v_inventory_position_latest` | `/data/synthmart/exports/inventory_exceptions/` | `run_reports` |

`marts/impala_inventory_exceptions.sql` is the Impala query behind the replenishment desk extract.
Shipments have no core fact: inventory health and replenishment read `stg_shipments` directly.

---

## 6. promo_pricing

Price changes and promotions into the daily price/promo grid, price elasticity and promotion
effectiveness.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.price_history` | `ingest_price_history` - `PriceHistoryIngestJob` | landing `price_history` | `synth_raw.price_history_raw` | `ingest_price_history` |
| 2 | `ingestion.promotions` | `ingest_promotions` - `ingestion/promotions_ingest.py` `PromotionsIngestJob` | landing `promotions` | `synth_raw.promotions_raw` | `ingest_promotions` |
| 3 | `staging.price_history` | `stage_price_history` - `StagePriceHistoryJob` running `staging/stg_price_history_load.hql` (`business_dt`, `ingest_dt`) | `price_history_raw` | `synth_stage.stg_price_history` | `stage_customer_merch` |
| 4 | `staging.promotions` | `stage_promotions` - `engineering/staging/stage_promotions.py` `StagePromotionsJob` | `promotions_raw` | `synth_stage.stg_promotions` | `stage_customer_merch` |
| 5 | `core.dim_promotion` | `build_dim_promotion` - `engineering/core/dim_promotion_builder.py` `DimPromotionBuildJob` | `stg_promotions`, `dim_supplier` | `synth_core.dim_promotion` | `core_dimensions` |
| 6 | `core.price_promo_bridge` | `build_price_promo_bridge` - `engineering/core/price_promo_bridge.py` `PricePromoBridgeJob` (heavy step, excluded from `--step all`) | `stg_price_history`, `stg_promotions`, `dim_store`, `dim_product` | `synth_core.bridge_price_promo_daily` | `wf_heavy_backfill_weekly` / `price_promo_bridge_backfill` (rolling 56 days) |
| 7 | `features.price_elasticity` | `feat_price_elasticity` - `features/price_elasticity.py` `PriceElasticityJob` (log-log fit per SKU x store cluster, 52-week window) | `bridge_price_promo_daily`, `fact_sales_line`, `v_product_current`, `store_performance_features` | `synth_features.price_elasticity_features` (`as_of_week`) | `price_elasticity_backfill` (rolling 91 days) and `rolling_features` in `wf_heavy_backfill_weekly` |
| 8 | `marts.promo_effectiveness` | `mart_promo_effectiveness` - `analytics/promo_effectiveness.py` `PromoEffectivenessJob` (baseline, uplift, halo, cannibalisation, post-promo dip, ROI) | `dim_promotion`, `bridge_price_promo_daily`, `fact_sales_line`, `price_elasticity_features`, `v_product_current`, `dim_store` | `synth_mart.promo_effectiveness` (`promo_end_month`) | `wf_marts_reporting_daily` / `spark_marts` |
| 9 | heavy SQL | `marts/mart_promo_effectiveness.hql` (`history_mode=true`, `start_dt`, `end_dt`, `udf_jar`) | same | `promo_effectiveness` (5-year history) | `wf_heavy_backfill_weekly` / `promo_effectiveness_history` (switch `promoHistoryEnabled`) |
| 10 | `reports.promo` | `report_promo` - `reporting/promo_report.py` `PromoReportJob` | `promo_effectiveness` | `/data/synthmart/exports/promo/` | `run_reports` (weekly) |

The Spark job covers the incremental daily path (promotions whose post window just closed); the HQL
history mode rebuilds everything weekly on the heavy queue. Their baselines differ (RDE-2374), so
compare months written by the same path only.

---

## 7. market_basket

SKU pair affinity per store cluster and fiscal period, and the top-N recommendations served to the
web store.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `features.store_performance` | `feat_store_performance` (pipeline `exec_kpi`, provides the store clusters) | see chain 10 | `store_performance_features` | `features_period_end` |
| 2 | `features.basket_affinity` | `feat_basket_affinity` - `features/basket_affinity.py` `BasketAffinityJob` (rolling 13 periods; salting of hot SKUs) | `fact_sales_line`, `fact_sales_txn`, `v_product_current`, `store_performance_features` | `synth_features.basket_affinity_pairs` (`period_id`) | `wf_heavy_backfill_weekly` / `rolling_features` (due at fiscal period end) |
| 2b | heavy | `basket_affinity_history` (Spark backfill) or `marts/heavy_basket_affinity_history.hql` (`start_dt`, `end_dt`, `udf_jar`) | same | `basket_affinity_pairs` | `wf_heavy_backfill_weekly` / `basket_affinity_history` (switch `basketHistoryEnabled`) |
| 3 | `marts.market_basket` | `mart_market_basket` - `analytics/market_basket_mart.py` `MarketBasketMartJob` running `marts/mart_market_basket_recommendations.hql` (`period_id`, `min_lift`, `top_n`) | `basket_affinity_pairs`, `v_product_current` | `synth_mart.market_basket_recommendations`, `/data/synthmart/exports/market_basket_recs/` (`_PUBLISH_STATUS.json`) | `spark_marts` (due at period end) |
| 4 | `marts.store_clustering` | `train_store_clustering` - `analytics/store_clustering.py` `StoreClusteringJob` (k-means, k=6) | `store_performance_features`, `dim_store` | `/data/synthmart/models/store_clustering_kmeans/<version>/` (centroids, manifest, assignments) | on demand (`run_marts.sh --steps store_clustering`) |

Store cluster `-1` in the recommendations means chain-wide. Recommendations are published to
`ecom.product_recommendations` by `JdbcReportPublisherJob` only when `_PUBLISH_STATUS.json` says
`"publish": true`.

---

## 8. web_analytics

Hourly clickstream into sessions and multi-touch attribution.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `ingestion.clickstream` | `ingest_clickstream` - `ingestion/clickstream_ingest.py` `ClickstreamIngestJob` (`--hour HH`) | landing `clickstream` | `synth_raw.clickstream_events_raw` (`ingest_dt`, `ingest_hour`) | `wf_clickstream_hourly` / `ingest_clickstream_hour` |
| 2 | `staging.clickstream` | `stage_clickstream` - `engineering/staging/stage_clickstream.py` `StageClickstreamJob` (`sa_*` UDFs, URL parsing, bot flag, dedup) | `clickstream_events_raw` | `synth_stage.stg_clickstream_events` | `wf_clickstream_hourly` / `stage_clickstream_hour`; daily in `stage_sales_digital` |
| 3 | `core.web_sessions` | `build_web_sessions` - `engineering/core/web_sessionization.py` `WebSessionizationJob` (30-minute timeout, midnight carry-over, order attribution) | `stg_clickstream_events`, `stg_ecom_orders`, `dim_customer` | `synth_core.fact_web_sessions` | `core_facts` |
| 3b | heavy | `web_sessionization_backfill` (`mode=backfill`, 7-day chunks) | same | `fact_web_sessions` | `wf_heavy_backfill_weekly` / `web_sessionization_backfill` (switch `sessionBackfillEnabled`) |
| 4 | `marts.attribution` | `analysis_attribution` - `analytics/attribution_model.py` `AttributionModelJob` | `fact_web_sessions`, `stg_ecom_orders` | `/data/synthmart/exports/attribution/` | on demand |

---

## 9. finance_margin

Fiscal period margin bridge for the finance close, margin report and return-rate analysis.
CRITICAL SLA at period end: by 14:00 UTC on the first business day after the period.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | SQL | `marts/mart_margin_summary.hql` (`fiscal_period_id`, `period_start_dt`, `period_end_dt`) | `v_sales_enriched`, `fact_returns`, dims | `synth_mart.margin_summary` | `wf_marts_reporting_daily` / `mart_margin_summary` (period end) |
| 2 | `marts.margin_analysis` | `analysis_margin_analysis` - `analytics/margin_analysis.py` `MarginAnalysisJob` (margin bridge export) | `margin_summary`, `v_sales_enriched` | `/data/synthmart/exports/margin_bridge/` | `wf_marts_reporting_daily` / `margin_analysis` |
| 3 | `reports.finance_margin` | `report_finance_margin` - `reporting/finance_margin_report.py` `FinanceMarginReportJob` (`--param region=`, `category=`) | `margin_summary` | `/data/synthmart/exports/finance_margin/` | `run_reports` (period end) |
| 4 | `marts.return_rate_analysis` | `analysis_return_rate_analysis` - `analytics/return_rate_analysis.py` `ReturnRateAnalysisJob` | `fact_returns`, `fact_sales_line`, `v_product_current`, `dim_store` | `/data/synthmart/exports/return_rate_analysis/` | on demand (weekly cadence in `run_marts.py`) |

Period re-runs requested by Finance: `scripts/run_marts.sh --sql marts/mart_margin_summary.hql
--run-date <period end>` followed by `run_marts.sh --steps margin_analysis` and `run_reports.sh
<period end> --steps finance_margin`.

---

## 10. exec_kpi

Store KPIs per fiscal period and the executive scorecard with targets, last year and RAG status.

| # | Step | Job / module | Reads | Writes | Oozie |
|---|---|---|---|---|---|
| 1 | `features.store_performance` | `feat_store_performance` - `features/store_performance_features.py` `StorePerformanceFeaturesJob` (comparable growth, store cluster assignment) | `fact_sales_txn`, `fact_returns`, `fact_inventory_daily`, `dim_store` | `synth_features.store_performance_features` (`fiscal_period_id`) | `features_period_end` |
| 2 | `marts.exec_kpi` | `mart_exec_kpi` - `analytics/exec_kpi_builder.py` `ExecKpiBuildJob`; base rows from `marts/mart_exec_kpi_dashboard.hql` and `marts/mart_demand_forecast_accuracy.hql` (`report_dt`) | `daily_store_sales`, `margin_summary`, `weekly_category_performance`, `inventory_health`, `customer_360`, `promo_effectiveness`, `store_performance_features`, `demand_forecast`, `fact_sales_line`, `dim_date`, `dim_store`, `v_product_current` | `synth_mart.exec_kpi_dashboard` (`report_dt`) | `spark_marts` (last of the five) |
| 3 | `reports.exec_dashboard` | `report_exec_dashboard` - `reporting/exec_dashboard_export.py` `ExecDashboardExportJob` | `v_exec_kpi_latest`, `exec_kpi_dashboard` (`kpi_detail`) | `/data/synthmart/exports/exec_dashboard/`, dashboard API | `run_reports` |
| 4 | `reports.tableau_refresh` | `report_tableau_refresh` - `TableauExtractRefreshJob` (skipped when the export failed) | `exec_kpi_dashboard` | Tableau extract "SynthMart Executive KPIs" | `run_reports` |

KPI targets come from `business.kpi_targets`; RAG via `common/business_rules.py` `rag_status`
(AMBER within 5 % of target). `v_exec_kpi_latest` has no `kpi_detail` (complex type), so readers take
it from the table.

---

## 11. data_quality

Runs after the marts and reports as the last action of `wf_daily_master`
(`scripts/run_dq_checks.sh <date> --steps all`, runner `run_dq.py`, no fail-fast).

| # | Step | Job / module | Reads | Writes |
|---|---|---|---|---|
| 1 | `dq.dq_checks` | `dq_checks` - `monitoring/dq_runner.py` `DataQualityJob` (`config/dq_rules.yaml`, LEGACY_EXPRESSION rules through `monitoring/dq_rules_catalog.py`) | stage, core, feature and mart tables | `synth_audit.dq_check_results` |
| 2 | `dq.reconciliation` | `dq_reconciliation` - `monitoring/row_count_reconciler.py` `RowCountReconciliationJob` | control files, raw, stage, core, `job_run_log` | `synth_audit.row_count_reconciliation` |
| 3 | `dq.sla` | `dq_sla` - `monitoring/sla_monitor.py` `SlaMonitorJob` (beeline `INSERT ... VALUES` into the ACID table) | `job_run_log`, `sla_breach_log` | `synth_audit.sla_breach_log` |
| 4 | `dq.schema_drift` | `dq_schema_drift` - `monitoring/schema_drift_detector.py` `SchemaDriftJob` | landing files, `loyalty_event.avsc` | `dq_check_results` |
| 5 | `dq.partition_health` | `dq_partition_health` - `monitoring/partition_health_checker.py` `PartitionHealthJob` (small files, empty partitions) | `/data/synthmart/raw`, `/data/synthmart/warehouse`, `/user/hive/warehouse` | `dq_check_results` |
| 6 | `dq.freshness` | `dq_freshness` - `DataFreshnessJob` (`sla.freshness`) | stage / core / feature / mart tables | `dq_check_results` |
| 7 | `dq.model_drift` | `dq_model_drift` - `monitoring/model_drift_monitor.py` `ModelDriftMonitorJob` (PSI) | `customer_model_scores`, RFM, behaviour, `demand_forecast` | `dq_check_results` |
| 8 | `dq.job_metrics` | `dq_job_metrics` - `monitoring/job_metrics_collector.py` `JobMetricsJob` | `job_run_log` | `/data/synthmart/exports/job_metrics/`, Graphite |
| 9 | `dq.audit_report` | `dq_audit_report` - `monitoring/audit_report.py` `AuditReportJob` | audit tables, `v_dq_failures_recent` | `/data/synthmart/exports/audit_report/`, e-mail |

DQ semantics: a failing CRITICAL rule gives FAIL, WARN/INFO failures give WARN, a rule that cannot be
evaluated gives ERROR; CRITICAL FAIL/ERROR is blocking. With `dqBlocking=true` the master workflow
routes `dq_status=FAIL` to the kill node.

---

## 12. maintenance (housekeeping)

| Step / file | Purpose | Schedule |
|---|---|---|
| `maintenance.compaction` - `engineering/compaction_job.py` `CompactionJob` (`maint_compaction`) | rewrite small-file partitions of `stg_clickstream_events`, `stg_pos_line_items`, `fact_sales_line`, `fact_web_sessions`, audit tables; Hive alternative `sql/maintenance/compact_small_files.hql` | `wf_maintenance_monthly` / `compaction` |
| `sql/maintenance/drop_expired_partitions.hql` | metastore partition retention for raw/stage/core/features/marts | `drop_expired_partitions` |
| `sql/maintenance/audit_retention_purge.hql` | ACID `DELETE` / `UPDATE` on `sla_breach_log`, auto-close of old breaches | `audit_retention_purge` |
| `run_maintenance.py --action purge_partitions` | delete HDFS directories of external partitions dropped above | `purge_partitions` |
| `run_maintenance.py --action msck_repair` / `ingestion.register_partitions` (`register_raw_partitions`) | register raw partition directories missing from the metastore | `msck_repair`, on demand |
| `scripts/impala_refresh.sh --compute-stats` | `sql/maintenance/compute_stats_impala.sql`, HDFS cache pools | `impala_compute_stats` |
| `scripts/hdfs_landing_housekeeping.sh` | landing / archive / reject / tmp retention | edge-node cron 05:30 UTC |

The final `purge_old_snapshots` action of `wf_maintenance_monthly` points at a script that no longer
exists; see [known_defects_and_legacy.md](known_defects_and_legacy.md).
