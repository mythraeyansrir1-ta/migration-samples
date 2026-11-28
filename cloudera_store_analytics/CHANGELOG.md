# Changelog

All notable changes to `store_analytics` (SynthMart Retail Analytics Data Mart). Releases are tagged
`vMAJOR.MINOR.PATCH`; the version lives in `src/store_analytics/version.py`. Tickets refer to the RDE
Jira project unless noted. Dates are the production deployment dates.

Format: Added / Changed / Fixed / Removed / Deprecated / Known issues per release.

## [Unreleased]

### Planned
- Remove the `purge_old_snapshots` action from `wf_maintenance_monthly` and the retired
  `stg_clickstream_events_old` statement from `drop_expired_partitions.hql` (known defects D6, D7).
- Retire the Hive POS staging loads (RDE-1720).
- Promote `churn_gbt` 5.0.0 once the shadow evaluation shows the required AUC gain.

## [3.14.2] - 2024-11-12

### Fixed
- `run_heavy_backfill.py`: a resumed run no longer re-runs chunks recorded as `PARTIAL` when
  `--param fail_fast=false` was used for the original run (RDE-2716).
- `ExecDashboardExportJob`: `kpi_detail` read from `synth_mart.exec_kpi_dashboard` again after a
  regression that read the view (RDE-2730).
- `scripts/replay_failed_partitions.py`: business dates ordered oldest first across jobs (RDE-2731).

### Changed
- `config/heavy_jobs.yaml`: runtime estimates of `basket_affinity_history` refreshed after the
  FY2024 P10-P12 runs (26 h typical, 31 h worst case).

## [3.14.1] - 2024-09-30

### Fixed
- `ChurnScoringJob`: challenger shadow rows no longer overwrite the champion rows of the same
  `score_dt` when both versions share a model family partition (RDE-2589).
- `DataFreshnessJob`: `stg_fx_rates` lag of 3 days honoured on long weekends (RDE-2593).
- `stage_clickstream`: bot user agents of the collector SDK 6 recognised (RDE-2601).

## [3.14.0] - 2024-08-19

### Added
- `customer_model_scores.is_champion`; `churn_gbt` 5.0.0-rc1 scored as challenger in shadow mode
  next to champion 4.2.0 (RDE-2531).
- `ChampionChallengerJob` writes its evaluation JSON under
  `/data/synthmart/models/churn_gbt/evaluations/`; promotion stays a config change
  (`auto_promote: false`).

### Changed
- `ModelDriftMonitorJob` (`dq_model_drift`) checks the challenger score distribution as well.

## [3.13.0] - 2024-04-15

### Added
- Impala sampled statistics with extrapolation on `fact_sales_line`, `fact_inventory_daily` and
  `bridge_price_promo_daily` (RDE-2455).
- Salting of hot SKUs in `BasketAffinityJob` pair generation (`hot_sku_threshold`, `salt_buckets`)
  (RDE-2471).

### Changed
- `basket_affinity_history` chunked by single fiscal periods (was three).

## [3.12.1] - 2024-02-06

### Fixed
- `LateArrivingHandler.affected_partitions` returned the window start twice for receipts arriving
  exactly `late_window_days` late (RDE-2511).
- FX carry-forward over the FY2023 53rd week (RDE-2441).

## [3.12.0] - 2024-01-08

### Added
- `exec_kpi_dashboard.kpi_detail` map; kept out of `v_exec_kpi_latest` (complex type) (RDE-2388).
- Rolling mode of the period features fills gaps in the 13-period window and recomputes periods hit
  by late arrivals (RDE-2390).

## [3.11.0] - 2023-11-20

### Changed
- `dim_store.is_comparable` recomputed per fiscal period from `comparable_store_min_periods`
  (RDE-2341).
- `mart_daily_store_sales.hql`: promo and loyalty shares exclude return transactions (RDE-2190).

## [3.10.0] - 2023-09-11

### Changed
- Retention aligned with `config/base.yaml` (`retention.*`); audit retention 730 days; daily customer
  and inventory snapshots on `snapshot_cutoff_dt` (RDE-2290).
- `mart_customer_360.hql` segment and next-best-action rules re-aligned with
  `Customer360BuildJob` (RDE-2102).
- `coord_daily_master` SLA windows aligned with `config/sla.yaml` (RDE-2290).

## [3.9.0] - 2023-06-12

### Added
- `store_cluster_id` and `cluster_label` in `store_performance_features`; store clustering model
  `store_clustering_kmeans` (k = 6) trained by `StoreClusteringJob` (RDE-2207).

### Changed
- `stg_pos_transactions.dup_count` documents copies received, not copies removed (RDE-2177).

### Removed
- `scripts/purge_old_snapshots.sh`; snapshot purging handled by `run_maintenance.py --action
  purge_partitions` (RDE-2140).

### Known issues
- `wf_maintenance_monthly` still calls the removed script in its last action (D6).

## [3.8.0] - 2023-04-03

### Added
- `SchemaDriftJob` (`dq_schema_drift`) comparing landing files and the Avro schema with the DDL.
- `margin_summary` promo share split by `promo_type` (RDE-2131).

### Changed
- `daily_store_sales` LY figures on the 364-day comparable date (`ly_net_amt`, `yoy_growth_pct`)
  (RDE-2110).
- `loyalty_event.avsc` v3 (`reason_cd`); schema file replaced, no DDL change (RDE-2102).

## [3.7.0] - 2023-02-27

### Changed
- Audit tables relocated to `/data/synthmart/audit`; `sla_breach_log` re-created as Hive ACID (ORC),
  written by `SlaMonitorJob` through beeline.
- `basket_affinity_pairs` from 64 to 256 buckets (hot SKUs made single buckets too large) (RDE-2051).
- `dq_check_results` extended for drift and partition health checks (RDE-2066).
- Inventory exception report joins `v_product_current` (RDE-2012).

## [3.6.0] - 2022-11-28

### Added
- `synth_features.customer_ltv_history` (60 monthly snapshots) and `CustomerLtvHistoryJob`;
  `customer_ltv_rebuild` heavy workload (RDE-1902, RDE-1915).
- `churn_gbt` 4.x (tree-ensemble evaluator in `scoring/model_loader.py`, Platt calibration).
- `dim_customer.contact_channels` for the CRM extract (RDE-1970).

### Changed
- WMS 2.0 layout: `location_type` widened from 3 to 5 characters, record length 72 -> 74
  (RDE-1952).

## [3.5.0] - 2022-09-19

### Added
- PII tagging (`synthmart.pii`) for the data catalog crawler (RDE-1780).
- Impala incremental statistics (full stats on `fact_sales_line` took 3 hours) (RDE-1840).

### Removed
- Clickstream v2 cutover finished; pre-v2 stage copy `stg_clickstream_events_old` retired
  (RDE-1874).

### Known issues
- `drop_expired_partitions.hql` still references the retired table (D7).

## [3.4.0] - 2022-07-11

### Added
- Late arrivals: lines up to `late_arrival_window_days` (7) late rewrite their original `sale_dt`
  partition, `is_late_arrival` flag; `mart_daily_store_sales.hql` rebuilds the last 7 days
  (RDE-1733, RDE-1655).
- Audit report ordering by severity (RDE-1752).

### Changed
- `sla_breach_log` compaction thresholds; INFO breaches kept 90 days (RDE-1719).

## [3.3.0] - 2022-05-23

### Added
- `synth_mart.market_basket_recommendations` and `MarketBasketMartJob` (RDE-1688).
- `stg_fx_rates.is_carried_forward` and the FX gap fill `stg_fx_rates_backfill.hql` (RDE-1702).
- Legacy MLlib propensity fallback in `mart_customer_360.hql` (RDE-1688).

## [3.2.0] - 2022-04-04

### Added
- `basket_affinity_pairs` and `price_elasticity_features` with `BasketAffinityJob` and
  `PriceElasticityJob` (RDE-1622).
- `synth_mart.promo_effectiveness` via `PromoEffectivenessJob` (incremental) and
  `mart_promo_effectiveness.hql` (history) (RDE-1650).
- `config/heavy_jobs.yaml`, `jobs/run_heavy_backfill.py`, `coord_heavy_backfill_weekly`
  (weekend window agreed in RDE-1560).
- Feature table retention by fiscal period and month (RDE-1625).

## [3.1.0] - 2022-02-14

### Added
- `synth_core.fact_web_sessions` and `WebSessionizationJob` (RDE-1588).
- `synth_core.bridge_price_promo_daily` and `PricePromoBridgeJob` (RDE-1592).
- `exec_kpi_dashboard.status_sort` for Tableau tile ordering (RDE-1614).

### Changed
- `auto.purge` on all stage tables (RDE-1601).

## [3.0.0] - 2021-11-29

### Added
- `engineering/core/fact_sales_builder.py` (`FactSalesBuildJob`): one builder for POS and
  e-commerce lines, transaction discounts allocated with the remainder rule, SCD2 as-of key lookups,
  FX carry-forward.
- `engineering/core/fact_returns_builder.py` (`FactReturnsBuildJob`) with the 90-day original sale
  lookback (RDE-1402).
- Step registry and the `jobs/run_*.py` runners with `sa-run-*` console scripts; Oozie workflows call
  the runners instead of individual job scripts.
- Clickstream v2 stage layout for collector SDK 5 (`properties`, `is_bot`) (RDE-1490).

### Changed
- Late CDC records older than the open SCD2 version are ignored (RDE-1488, ADR-002 amendment).

### Deprecated
- `legacy/v1_fact_sales_builder.py` (kept for FY2021 restatements) and `legacy/hive_context_etl.py`
  (fact_returns DR path).

## [2.10.0] - 2021-10-11

### Added
- `synth_mart.demand_forecast` and `synth_mart.inventory_health` (RDE-1444).
- `days_of_supply`, `avg_daily_units_28d` on `fact_inventory_daily` (RDE-1444).

### Changed
- Amounts from DOUBLE to `DECIMAL(18,2)`, unit cost `DECIMAL(18,4)`; partitions rebuilt by a one-off
  Spark backfill (RDE-1432).

## [2.9.0] - 2021-08-09

### Added
- `synth_mart.customer_model_scores` and `synth_mart.customer_360` (Spark builder primary,
  `mart_customer_360.hql` kept for backfills) (RDE-1290, RDE-1352).
- `fx_rate_to_usd` and `*_usd` amounts for the Canadian stores (RDE-1277).
- `dim_customer.is_deleted` (soft deletes) (RDE-1316).

### Changed
- `spark.sql.execution.arrow.enabled` off on the cluster (timestamp shifts in `toPandas`) (RDE-1290).

## [2.8.0] - 2021-06-21

### Added
- `synth_mart.exec_kpi_dashboard` and the executive dashboard export (RDE-1201).
- Impala serving of the reporting marts, `config/impala/refresh_tables.txt`,
  `scripts/impala_refresh.sh` (ADR-003); HDFS caching of the hottest marts (RDE-1210).
- `dim_customer` bucketed by `loyalty_id` (64) for the Hive customer 360 backfill (RDE-1240).

### Changed
- `coord_daily_master` waits on the control `_SUCCESS` datasets instead of a fixed start (RDE-1210).
- Partition-level Impala refresh for the append-only marts (RDE-1228).

## [2.7.0] - 2021-04-26

### Added
- `synth_audit` database: `job_run_log`, `dq_check_results`, `sla_breach_log` (RDE-1102);
  `row_count_reconciliation` (RDE-1137).
- `store_performance_features` (RDE-1110).
- `fact_sales_line.allocated_txn_discount_amt`; `net_amt` now after transaction-level discounts
  (RDE-1150).

## [2.6.0] - 2021-02-15

### Changed
- **CDH 6.3 upgrade** (Hive 2.1, SPARK2 parcel): `synth_core` and `synth_features` re-created as
  EXTERNAL Parquet under `/data/synthmart/warehouse` (ADR-001); managed partitions dropped with PURGE
  (RDE-1015).
- Hive 2.1 return type fixes in the staging HQL (`date_sub`, `DIV`) (RDE-1019).

### Added
- `synth_mart.margin_summary` for the finance period close (RDE-1030).
- `dim_promotion` (RDE-1044); first version of `job_run_log` (RDE-1052).

## [2.5.0] - 2020-12-14

### Added
- `daily_store_sales` and `weekly_category_performance` marts on the new HQL (RDE-940, RDE-962).
- `product_demand_features` for the demand forecast (RDE-902).
- `stg_fx_rates` from the finance daily rates (RDE-955).
- `dim_supplier` from the ERP supplier master (RDE-981).
- `DimDateBuildJob`; `rebuild_dim_date.hql` kept as DR path (RDE-948).

## [2.4.0] - 2020-09-28

### Added
- `synth_features` layer: `customer_rfm_daily` and `customer_behavior_features` (RDE-866, RDE-871).
- `fact_loyalty_ledger` with running points balance (RDE-880).

### Changed
- POS staging moved to Spark; `stg_pos_*_load.hql` kept as DR path (RDE-812).

## [2.3.0] - 2020-07-27

### Added
- `reporting/daily_sales_report.py` and `monitoring/alerting.py` (RDE-702).
- `shipments_raw`, `stg_shipments` with transit days and late flag (RDE-760, RDE-762).
- First promotion uplift and ROI evaluation (RDE-820).

### Removed
- Cron entry of `legacy/legacy_report_mailer.py` (script kept, Python 2 only).

## [2.2.0] - 2020-06-22

### Added
- `inventory_snapshot_raw` on RegexSerDe for the WMS fixed-width extract (RDE-733).
- `fact_inventory_daily` and the inventory exception report (RDE-741, RDE-742).

## [2.1.0] - 2020-04-27

### Changed
- CRM switched from daily full extracts to CDC (`cdc_op`, `cdc_ts`); full extract kept as fallback;
  e-mail and phone stored as salted hashes (RDE-640).
- `product_catalog_raw` on OpenCSVSerde (names and attributes contain commas) (RDE-640).
- CRM deletes handled as soft deletes (RDE-512).

## [2.0.0] - 2020-03-16

### Changed
- **Spark 2.4 and Anaconda Python 3.6** for all scheduled jobs; Python 2.7 / Spark 1.6 code frozen
  under `legacy/`.
- `dim_product` and `dim_customer` moved to SCD type 2 (ADR-002, RDE-570).
- `mart_daily_store_sales.hql` replaces the RDD aggregation of `daily_store_sales_v1` (RDE-518).

### Added
- `stg_returns` and `fact_returns` (RDE-455, RDE-456).
- gzip landing files (RDE-598).

### Removed
- `synth_mart.daily_store_sales_v1` dropped from the metastore after the Finance sign-off of the
  FY2019 numbers.

## [1.3.0] - 2019-12-16

### Added
- `clickstream_events_raw` (hourly partitions) and `stg_clickstream_events` (RDE-377, RDE-381).
- `promotions_raw`, `stg_promotions` (RDE-412, RDE-415).
- Holiday list for Black Friday reporting (RDE-404).

## [1.2.0] - 2019-10-28

### Added
- `ecom_orders_raw` on the hcatalog JsonSerDe and `stg_ecom_orders` (RDE-305, RDE-318).
- WEB and APP orders in the sales facts, `channel` column (RDE-330).

## [1.1.0] - 2019-09-02

### Added
- `dim_customer` (RDE-266).
- 4-5-4 fiscal calendar with 53-week years in `dim_date` (RDE-236).

## [1.0.0] - 2019-07-01

First production release on CDH 5.16 (Spark 1.6, Python 2.7 parcel).

### Added
- Databases `synth_raw`, `synth_stage`, `synth_core`, `synth_mart` (RDE-101).
- POS raw tables for the StoreLine v7 extract and Hive staging loads (RDE-112, RDE-140).
- `customer_master_raw` (daily full CRM extract), `product_catalog_raw`, `price_history_raw`,
  `returns_raw` (RDE-118, RDE-147, RDE-152, RDE-201).
- `dim_date`, `dim_store`, `dim_product` (type 1) (RDE-188); `fact_sales_line` and `fact_sales_txn`,
  STORE channel only (RDE-195).
- `daily_store_sales_v1` built by `old_sales_aggregator.py`; daily sales e-mail
  (`legacy_report_mailer.py`).
- Partition retention script (RDE-221).
