# Data model

Owner: Retail Data Engineering · Related: [pipelines.md](pipelines.md),
[ADR-001](adr/ADR-001-external-parquet-core-tables.md), [ADR-002](adr/ADR-002-scd2-dimension-strategy.md),
[ADR-003](adr/ADR-003-impala-for-mart-serving.md), generated table pages `data_dictionary/synth_*.md`.

The warehouse has **60 tables and 8 views in six Hive databases**. Sources of truth, in this order:

1. `sql/ddl/**` - DDL (column order is the write contract: `SparkJob.write_table` inserts positionally);
2. `src/store_analytics/common/table_registry.py` - `Tables.<CONST>` names and `TABLE_METADATA`
   (layer, external/managed, format, partitioning, bucketing, location);
3. `src/store_analytics/common/schema_registry.py` - Spark schemas parsed from the same definitions;
4. `sql/views/*` - view definitions.

`tests/sql/test_sql_ddl_catalog.py` keeps the three in step.

## Contents

* [Layers](#layers)
* [Keys](#keys)
* [synth_raw](#synth_raw-12-tables)
* [synth_stage](#synth_stage-14-tables)
* [synth_core](#synth_core-13-tables-4-views)
* [synth_features](#synth_features-7-tables-1-view)
* [synth_mart](#synth_mart-10-tables-2-views)
* [synth_audit](#synth_audit-4-tables-1-view)
* [Slowly changing dimensions](#slowly-changing-dimensions-scd2)
* [Bucketing](#bucketing)
* [The ACID table](#the-acid-table)
* [Conventions](#conventions)

## Layers

| Database | Kind | Format | Location | Writers | Retention |
|---|---|---|---|---|---|
| `synth_raw` | EXTERNAL | TEXTFILE / JSON / Avro / regex | `/data/synthmart/raw/<feed>/` | ingestion jobs | 400 days |
| `synth_stage` | MANAGED | Parquet (snappy), `auto.purge` | `/user/hive/warehouse/synth_stage.db/` | staging jobs, SQL-driven stages, JDBC extracts | 120 days (price history, FX: never) |
| `synth_core` | EXTERNAL | Parquet (snappy) | `/data/synthmart/warehouse/core/<table>/` | core builders | 2555 days; dims never |
| `synth_features` | EXTERNAL | Parquet (snappy) | `/data/synthmart/warehouse/features/<table>/` | feature jobs, heavy SQL | 2555 days; daily customer snapshots 400 days |
| `synth_mart` | MANAGED | Parquet (snappy) | `/user/hive/warehouse/synth_mart.db/` | Spark mart builders, mart HQL, scoring | 2555 days; customer snapshots / inventory health 400 days |
| `synth_audit` | EXTERNAL (+1 managed ACID) | Parquet; ORC for `sla_breach_log` | `/data/synthmart/audit/<table>/` | `common/audit.py`, monitoring jobs | 730 days |

Databases are created by `sql/ddl/000_create_databases.hql`. External layers keep data outside the Hive
warehouse so that a `DROP TABLE` or a metastore rebuild never deletes data (ADR-001); dropping an
external partition only removes the metastore entry, and `run_maintenance.py --action purge_partitions`
deletes the directory afterwards.

## Keys

* Every dimension has a BIGINT surrogate key `<entity>_sk`; `date_sk` is the INT `yyyymmdd`.
* Keys are dense, start at 1 and are **never reused**: a rebuild keeps the keys already handed out and
  numbers new members after the current maximum (`engineering/core/surrogate_keys.py`,
  `assign_surrogate_keys`, `max_surrogate_key`, `lookup_surrogate_key`).
* `-1` (`UNKNOWN_SK` in `common/constants.py`) is the unknown member. Facts whose natural key is
  missing or not (yet) in the dimension get `-1` instead of NULL, so inner joins in Impala do not
  silently drop sales. `dim_product`, `dim_customer` and `dim_store` carry an explicit `-1` row.
* Facts keep the natural keys (`store_id`, `sku_id`, `loyalty_id`) next to the surrogate keys, so a
  late dimension can be repaired without rebuilding the fact.
* SCD2 lookups are **as of the event timestamp** (`sale_ts`, `event_ts`): the version whose
  `[effective_start_ts, effective_end_ts]` contains it.
* New members are numbered with `row_number()` over a global window (fine for daily deltas); first
  loads of large dimensions use `method="zip"` (`RDD.zipWithIndex`, RDE-1311).

---

## synth_raw (12 tables)

External tables over the files as landed, one directory per ingest date. DDL:
`sql/ddl/raw/010_raw_pos_ecom.hql`, `020_raw_customer_digital.hql`, `030_raw_merchandising.hql`,
`040_raw_supply_chain.hql`. Column order of the delimited files equals the DDL.

| Table | Feed | SerDe / format | Partitions | Notes |
|---|---|---|---|---|
| `pos_transactions_raw` | `pos_transactions` | LazySimpleSerDe `\|`, header skipped | `ingest_dt` | receipt headers, `txn_type` SALE / RETURN / VOID / NO_SALE |
| `pos_line_items_raw` | `pos_line_items` | LazySimpleSerDe `\|` | `ingest_dt` | receipt lines |
| `ecom_orders_raw` | `ecom_orders` | hcatalog JsonSerDe | `ingest_dt` | nested `items`, `ship_to`, `payment`, `device_info` map |
| `clickstream_events_raw` | `clickstream` | hcatalog JsonSerDe | `ingest_dt`, `ingest_hour` | hourly web/app events, `properties` map |
| `customer_master_raw` | `customer_master` | LazySimpleSerDe `\|` | `ingest_dt` | CRM CDC (`cdc_op` I/U/D, `cdc_ts`); also target of the full extract |
| `loyalty_events_raw` | `loyalty_events` | AvroSerDe, `avro.schema.url` = `/apps/synthmart/schemas/loyalty_event.avsc` | `ingest_dt` | points ledger events |
| `product_catalog_raw` | `product_catalog` | OpenCSVSerde (quoted) | `ingest_dt` | names and attributes contain commas |
| `price_history_raw` | `price_history` | LazySimpleSerDe `,`, windows-1252 | `ingest_dt` | `store_id = ALL` means chain-wide |
| `inventory_snapshot_raw` | `inventory_snapshot` | RegexSerDe, 74-char fixed width | `snapshot_dt` | layout `store_id(5) sku_id(10) 5x qty(7) snapshot_ts(19) location_type(5)` |
| `shipments_raw` | `shipments` | LazySimpleSerDe `,` | `ingest_dt` | DC to store shipments |
| `promotions_raw` | `promotions` | hcatalog JsonSerDe | `ingest_dt` | promotion master records |
| `returns_raw` | `returns` | LazySimpleSerDe `\|` | `ingest_dt` | store and online returns (`original_order_id` for online) |

Partitions are registered by the ingestion jobs; `sql/maintenance/msck_repair_raw.hql` and
`RegisterRawPartitionsJob` (`ingestion/raw_partition_register.py`) catch up missing ones.

## synth_stage (14 tables)

Typed, cleansed, de-duplicated copies of the feeds. DDL: `sql/ddl/stage/100_stage_sales_digital.hql`,
`110_stage_customer_merch_supply.hql`.

| Table | Grain | Partitions | Writer |
|---|---|---|---|
| `stg_pos_transactions` | txn_id x business date, latest copy of re-sent receipts | `business_dt` | `StagePosTransactionsJob` / `stg_pos_transactions_load.hql` (DR) |
| `stg_pos_line_items` | txn_id x line_nbr x business date | `business_dt` | `StagePosLineItemsJob` / `stg_pos_line_items_load.hql` (DR) |
| `stg_ecom_orders` | order_id, latest status snapshot in the load window (items nested) | `order_dt` | `StageEcomOrdersJob` |
| `stg_clickstream_events` | event_id (first copy of collector retries), bot flag | `event_dt` | `StageClickstreamJob` |
| `stg_customer_cdc` | customer_ref x ingest date, latest change of the day; e-mail and phone as salted SHA-256 | `ingest_dt` | `StageCustomerCdcJob` |
| `stg_loyalty_events` | event_id | `event_dt` | `StageLoyaltyEventsJob` |
| `stg_product` | sku_id, latest catalog snapshot (overwritten every run) | - | `StageProductJob` |
| `stg_price_history` | sku_id x store_id x price_type x effective_start_date | `ingest_dt` | `StagePriceHistoryJob` (`stg_price_history_load.hql`) |
| `stg_inventory_snapshot` | location x SKU x snapshot date (stores and DCs) | `snapshot_dt` | `StageInventorySnapshotJob` (`stg_inventory_snapshot_load.hql`) |
| `stg_shipments` | shipment_id x sku_id, latest status (transit days, late flag) | `ship_dt` | `StageShipmentsJob` (`stg_shipments_load.hql`) |
| `stg_promotions` | promo_id, latest version (overwritten every run) | - | `StagePromotionsJob` |
| `stg_returns` | return_id x SKU | `return_dt` | `StageReturnsJob` / `stg_returns_load.hql` (TRANSFORM) |
| `stg_store` | store_id incl. `S0900` (online DC), full ERP extract | - | `StoreMasterJdbcExtractJob` |
| `stg_fx_rates` | currency pair x rate date, `is_carried_forward` for gap days | `rate_dt` | `FxRatesJdbcExtractJob` + `stg_fx_rates_backfill.hql` |

## synth_core (13 tables, 4 views)

Conformed dimensions and facts. DDL: `sql/ddl/core/200_core_dimensions.hql`, `210_core_facts.hql`.

### Dimensions

| Table | Type | Grain | Keys | Notes |
|---|---|---|---|---|
| `dim_date` | static | one row per date, 2015-01-01 .. 2030-12-31 | `date_sk` = yyyymmdd | 4-5-4 fiscal attributes, `same_day_ly_date` (date - 364), holidays from `features/holiday_calendar.py` |
| `dim_store` | SCD1 | one row per store_id, closed stores kept with `close_date` | `store_sk`, natural `store_id` | `is_comparable` recomputed per fiscal period (13 complete periods) |
| `dim_product` | **SCD2** | one row per sku_id and version | `product_sk` per version, natural `sku_id` | tracked: name, brand, hierarchy, supplier, cost, price, attributes; `attributes` MAP |
| `dim_customer` | **SCD2** | one row per customer_ref and version | `customer_sk` per version, natural `customer_ref` | soft deletes (`is_deleted`), bucketed 64 x `loyalty_id`, PII restricted |
| `dim_supplier` | SCD1 | one row per supplier_id, full refresh from ERP | `supplier_sk` | lead time, rating band (PREFERRED / APPROVED / WATCHLIST / PROBATION / UNRATED) |
| `dim_promotion` | SCD1 | one row per promo_id (latest planner version) | `promo_sk` | promo type, discount, channels, funding supplier |

### Facts

| Table | Grain | Key | Partition | Typical daily volume |
|---|---|---|---|---|
| `fact_sales_line` | sold or returned line: POS receipt line or web/app order item | `sales_line_id` (channel + txn_id + line_nbr) | `sale_dt` | 18-22M |
| `fact_sales_txn` | POS receipt or web order | `txn_id` | `sale_dt` | 4.5-5M |
| `fact_returns` | return_id x SKU, matched to the original sale (90-day lookback) | `return_id`, `sku_id` | `return_dt` | 250k |
| `fact_inventory_daily` | location x SKU x snapshot date | `store_id`, `sku_id`, `snapshot_dt` | `snapshot_dt` | 95M |
| `fact_loyalty_ledger` | loyalty event, running balance per member | `event_id` | `event_dt` | 6M |
| `fact_web_sessions` | web or app session (30 min inactivity timeout) | `session_id` | `session_dt` | 25M |
| `bridge_price_promo_daily` | SKU x store x calendar date where ranged | `sku_id`, `store_id`, `calendar_dt` | `calendar_dt` | 48M |

Amounts: `*_amt` columns are in store currency unless the name ends in `_usd`; cost columns are USD.
Late lines (up to 7 days) rewrite their original partition and are flagged `is_late_arrival`.
Always filter `fact_sales_line` on `sale_dt` - `date_sk` or `sale_ts` filters alone scan every partition.

### Views

| View | Engine | Base | Purpose |
|---|---|---|---|
| `v_sales_enriched` | Hive | `fact_sales_line`, `dim_product`, `dim_store`, `dim_date`, `dim_promotion` | sales lines with product, store, fiscal and promotion attributes |
| `v_customer_current` | Hive | `dim_customer` | current, non-deleted customer versions |
| `v_product_current` | Hive | `dim_product` | current product versions |
| `v_inventory_position_latest` | Hive | `fact_inventory_daily`, `v_product_current`, `dim_store` | latest snapshot with product and store attributes |

## synth_features (7 tables, 1 view)

DDL: `sql/ddl/features/300_feature_tables.hql`. Feature specs and model feature sets:
`features/feature_definitions.py` (`get_feature_specs`, `MODEL_FEATURE_SETS`, `CUSTOMER_FEATURES`).

| Table | Grain | Partition | Bucketing | Cadence |
|---|---|---|---|---|
| `customer_rfm_daily` | customer (current `customer_sk`) x snapshot date | `snapshot_dt` | 32 x `customer_sk` | daily |
| `customer_behavior_features` | customer x snapshot date | `snapshot_dt` | - | daily |
| `customer_ltv_history` | customer x month since first purchase (dense grid) | `snapshot_month` | - | month end; full rebuild monthly (heavy) |
| `product_demand_features` | SKU x store x retail week | `week_start_dt` | - | weekly |
| `store_performance_features` | store x fiscal period (written after period end), incl. `store_cluster_id`, `cluster_label` | `fiscal_period_id` | - | period end |
| `basket_affinity_pairs` | ordered SKU pair x store cluster x fiscal period (support, confidence, lift) | `period_id` | 256 x `antecedent_sku` | period end; 3-year backfill (heavy) |
| `price_elasticity_features` | SKU x store cluster x as-of week (52-week window) | `as_of_week` | - | weekly; 5-year backfill (heavy) |

View `v_customer_features_latest` joins the latest RFM, behaviour and LTV snapshot per customer and is
the input of every customer scoring job, customer 360 and the model drift monitor.

The heavy HiveQL files create and drop scratch tables in this database (`tmp_ba_*`, `tmp_el_*`,
`tmp_pe_*`); they are not registered and must not be read by other jobs.

## synth_mart (10 tables, 2 views)

DDL: `sql/ddl/mart/400_mart_tables.hql`. Tables tagged `synthmart.serving=impala` are refreshed and
have statistics computed for Impala (ADR-003).

| Table | Grain | Partition | Writer | Impala |
|---|---|---|---|---|
| `daily_store_sales` | store x channel x business date, with comparable LY | `sale_dt` | `marts/mart_daily_store_sales.hql` | serving |
| `weekly_category_performance` | category x region x channel x retail week | `week_start_dt` | `marts/mart_weekly_category_performance.hql` | serving |
| `customer_360` | current customer x snapshot date (~40M per partition) | `snapshot_dt` | `Customer360BuildJob` (Hive backfill `mart_customer_360.hql`) | refreshed |
| `customer_model_scores` | customer x model version x score date within a model family; `is_champion` | `score_dt`, `model_family` | churn, propensity, legacy MLlib scoring | - |
| `demand_forecast` | SKU x store x forecast run x forecast week (1-8) | `forecast_run_dt` | `DemandForecastScoringJob` | refreshed |
| `promo_effectiveness` | promotion x category x region | `promo_end_month` | `PromoEffectivenessJob`, `mart_promo_effectiveness.hql` (history) | refreshed |
| `inventory_health` | store x SKU x snapshot date (ranged SKUs) | `snapshot_dt` | `InventoryHealthJob` | serving |
| `margin_summary` | region x store format x category x channel x fiscal period | `fiscal_period_id` | `marts/mart_margin_summary.hql` | serving |
| `market_basket_recommendations` | store cluster x anchor SKU x rank (top N; cluster -1 = chain) | `period_id` | `mart_market_basket_recommendations.hql` via `MarketBasketMartJob` | - |
| `exec_kpi_dashboard` | KPI x region (or ALL) x channel (or ALL) x report date; `kpi_detail` map | `report_dt` | `ExecKpiBuildJob` | serving |

Impala views (created with impala-shell, Impala dialect - Spark may refuse to expand them):

| View | Base | Purpose |
|---|---|---|
| `v_exec_kpi_latest` | `exec_kpi_dashboard` | KPI rows of the latest `report_dt` (no `kpi_detail`) |
| `v_store_sales_wow` | `daily_store_sales` | weekly store sales with week-over-week change |

`customer_360` and `customer_model_scores` are tagged `synthmart.pii=pseudonymous`.

## synth_audit (4 tables, 1 view)

DDL: `sql/ddl/audit/500_audit_tables.hql`.

| Table | Grain | Partition | Writer |
|---|---|---|---|
| `job_run_log` | one row per job run, appended at start (RUNNING) and at finish | `run_dt` | `common/audit.py` |
| `dq_check_results` | one row per executed rule / check run | `check_dt` | `DataQualityJob`, `SchemaDriftJob`, `PartitionHealthJob`, `DataFreshnessJob`, `ModelDriftMonitorJob` |
| `row_count_reconciliation` | feed x layer pair (control->raw, raw->stage, stage->core) x business date | `business_dt` | `RowCountReconciliationJob` |
| `sla_breach_log` | one row per detected SLA breach | `sla_dt` | `SlaMonitorJob` (beeline), `audit_retention_purge.hql` |

View `v_dq_failures_recent`: FAIL and ERROR results of the last 7 days (audit report, triage notebook).

---

## Slowly changing dimensions (SCD2)

`dim_product` and `dim_customer` keep history (decision record:
[ADR-002](adr/ADR-002-scd2-dimension-strategy.md)). Shared implementation:
`engineering/core/scd2_utils.py` (`compute_scd_hash`, `apply_scd2` -> `Scd2Result`).

Version layout:

| Column | Meaning |
|---|---|
| `<entity>_sk` | surrogate key of the version |
| natural key | `sku_id` / `customer_ref` |
| tracked attributes | a change opens a new version |
| type-1 attributes | overwritten on every version (e.g. `dim_customer.age_band`) |
| `scd_hash` | SHA-256 over the tracked attributes |
| `effective_start_ts` | first instant the version is valid (`cdc_ts` of the CRM change for customers) |
| `effective_end_ts` | next start minus one second; `9999-12-31 23:59:59` for the open version |
| `is_current` | exactly one per key |
| `is_deleted` | `dim_customer` only - CRM delete (`cdc_op = D`) adds a flagged version with PII removed |
| `load_ts` | write time |

Rules:

* several changes of one key in a batch become a chain of versions ordered by the effective timestamp;
* a record equal to the version before it (same hash, same delete flag) is dropped;
* records older than the open version are ignored (the CRM replays the last 48 hours after an outage,
  RDE-1488) - re-ordering history would change keys that facts already point to;
* `apply_scd2` returns the complete new dimension, which is written with a full overwrite;
* facts resolve keys as of the event timestamp and use `-1` when no version matches.

`v_customer_current` / `v_product_current` are the only supported way to read "current" rows.

## Bucketing

| Table | Buckets | Purpose |
|---|---|---|
| `synth_core.dim_customer` | 64 x `loyalty_id`, sorted | bucket map join in `mart_customer_360.hql` (Hive backfill) |
| `synth_features.customer_rfm_daily` | 32 x `customer_sk` | Hive scoring extract (RDE-1395) |
| `synth_features.basket_affinity_pairs` | 256 x `antecedent_sku` | hot-SKU skew; raised from 64 in RDE-2051 |
| `synth_audit.sla_breach_log` | 4 x `breach_id` | required by Hive ACID |

Spark 2.4 does not write Hive-compatible bucket files: the Spark writers repartition by the bucket
column so files cluster the same way, but the layout is not guaranteed. Keep
`hive.optimize.bucketmapjoin.sortedmerge` off for queries on these tables. Partitions of
`basket_affinity_pairs` written by `heavy_basket_affinity_history.hql` (Hive enforces bucketing) do have
real Hive bucket files; partitions written by `BasketAffinityJob` do not.

## The ACID table

`synth_audit.sla_breach_log` is the only transactional table: managed, ORC, bucketed,
`transactional=true`, with compaction thresholds tuned in RDE-1719. Spark 2.4 cannot write Hive ACID
tables, so:

* `SlaMonitorJob` inserts breaches with `INSERT ... VALUES` through beeline
  (`common/hive_utils.py` `beeline_query`);
* `sql/maintenance/audit_retention_purge.hql` (`run_dt`, `audit_cutoff_dt`, `info_cutoff_dt`,
  `auto_close_before_dt`) deletes old rows and auto-closes breaches open for more than 30 days with
  `DELETE` / `UPDATE`;
* `SqlRunner` refuses `DELETE`, `UPDATE` and `MERGE` and points to beeline;
* Spark 2.4 cannot read the ACID table reliably either, so `AuditReportJob` reads the breaches of the
  day through beeline (`sla_breaches()`).

## Conventions

* Partition values are ISO dates (`2024-01-15`), months `YYYY-MM`, fiscal periods `FY2023P02`; string
  comparison sorts them correctly.
* Percentages (`*_pct`) are percent units with 4 decimals (31.25 = 31.25 %); probabilities are 0..1.
* Money is `DECIMAL(18,2)`, unit cost `DECIMAL(18,4)` (RDE-1432).
* Every table carries `load_ts` (write time) unless noted.
* Table properties: `synthmart.pii`, `synthmart.serving`, `synthmart.scd.type`,
  `synthmart.retention.days`, `impala.enable.stats.extrapolation` on the largest facts.
