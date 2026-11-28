# SynthMart Retail Analytics Data Mart (`store_analytics`)

Batch analytics platform of **SynthMart Retail Group**: PySpark, Hive and Impala pipelines on the
`cdh-prod` Cloudera cluster (CDH 6.3), scheduled by Oozie. It turns the nightly store, web, CRM,
loyalty, merchandising and supply-chain feeds into conformed dimensions and facts, feature tables,
model scores, reporting marts and the executive KPI scorecard.

| | |
|---|---|
| Package | `synthmart-store-analytics`, importable as `store_analytics` |
| Current release | **3.14.2** (`src/store_analytics/version.py`, history in [CHANGELOG.md](CHANGELOG.md)) |
| Runtime | CDH 6.3, Spark 2.4 (SPARK2 parcel, `spark2-submit`), Hive 2.1, Impala 3.2, Oozie, Anaconda Python 3.6 |
| Owner | Retail Data Engineering (RDE), `retail-data-eng@synthmart.example`, on-call `retail-data-oncall@synthmart.example` |
| Tickets | Jira project RDE (`https://jira.synthmart.example/projects/RDE`) |
| Wiki | `https://wiki.synthmart.example/display/RDE/Store+Analytics` |
| Code owners | [CODEOWNERS](CODEOWNERS) |

> **This repository is synthetic test data.** SynthMart is a fictional company; every host, person,
> customer, store and number in here is generated. See [Synthetic data notice](#synthetic-data-notice)
> before reusing anything.

---

## Contents

1. [Business domain](#business-domain)
2. [Architecture overview](#architecture-overview)
3. [Repository structure](#repository-structure)
4. [Pipelines and processing chains](#pipelines-and-processing-chains)
5. [Data model summary](#data-model-summary)
6. [Shared and intermediate datasets](#shared-and-intermediate-datasets)
7. [Heavy workloads](#heavy-workloads)
8. [Cloudera technologies used](#cloudera-technologies-used)
9. [Configuration](#configuration)
10. [Running jobs](#running-jobs)
11. [Running the tests offline](#running-the-tests-offline)
12. [Notebooks and sample data](#notebooks-and-sample-data)
13. [Development workflow](#development-workflow)
14. [Metadata artifacts](#metadata-artifacts)
15. [Known defects and legacy code](#known-defects-and-legacy-code)
16. [Synthetic data notice](#synthetic-data-notice)
17. [Further documentation](#further-documentation)

---

## Business domain

SynthMart operates about 1,200 stores in four regions plus an online channel:

| Region | Name | Notes |
|---|---|---|
| `R01` | Harbor | |
| `R02` | Prairie | |
| `R03` | Summit | |
| `R04` | Coastal | Canadian stores, trading in CAD (converted to USD in core) |
| `ONL` | Online | web store and app, fulfilled from the online DC `S0900` |

Store formats are `HYPER`, `SUPER`, `EXPRESS` and `ONLINE_DC`. Sales channels are `STORE`, `WEB` and
`APP`. The assortment is ~250k SKUs in eight departments (`D10` Grocery, `D20` Home, `D30` Apparel,
`D40` Electronics, `D50` Beauty, `D60` Toys, `D70` Outdoor, `D80` Pharmacy; category codes `C1010`...
are listed in `src/store_analytics/common/constants.py`). The loyalty programme **SynthRewards** has
roughly 40M members in four tiers (BASIC, SILVER, GOLD, PLATINUM).

The business runs on a **4-5-4 retail calendar**: weeks start on Sunday and fiscal year N starts on
the Sunday closest to February 1 of year N. Fiscal periods are labelled `FY2023P12` (zero padded).
Last-year comparisons use the same weekday 364 days earlier. The reference business date used
throughout the code, tests and the sample extract is **2024-01-15** (FY2023, P12, fiscal week 51).
Business terms are defined in [data_dictionary/business_glossary.md](data_dictionary/business_glossary.md).

Main consumers of the platform:

* **Store Operations** - daily flash sales (07:00 Eastern), inventory exceptions;
* **Merchandising / Pricing & Promo** - weekly category performance, promotion effectiveness,
  price elasticity, market basket recommendations;
* **Finance Planning** - fiscal period margin bridge and margin report (period close);
* **CRM & Marketing / Customer Data Science** - customer 360, churn and propensity scores,
  next best action, LTV and cohort retention;
* **Supply Chain** - inventory health, replenishment advice, supplier scorecard;
* **Executive leadership** - KPI scorecard (Tableau and the dashboard API).

Identifier formats used everywhere: store `S`+4 digits, DC `DC01`-`DC04`, SKU `SKU`+7 digits,
loyalty id `L`+9 digits, CRM reference `CRM`+8 digits, POS transaction
`T`+store+yyyymmdd+5-digit sequence, web order `W`+10 digits, promotion `PRM`+6 digits, supplier
`SUP`+5 digits, shipment `SHP`+9 digits, PO `PO`+8 digits, return `RTN`+9 digits.

---

## Architecture overview

Data moves through six Hive databases, one per layer. Raw data is landed as files by the upstream
push agents (SFTP) or pulled over JDBC; everything after that is Spark (with a few HiveQL and Impala
SQL files where Hive or Impala is the better tool). Detail: [docs/architecture.md](docs/architecture.md).

```
 upstream systems                 HDFS /data/synthmart                       consumers
 ----------------                 --------------------                       ---------
 POS StoreLine  --SFTP-->  landing/<feed>/<yyyymmdd>/  + control/*.ctl
 Web store      --SFTP-->        |  ingestion (validate, reject, archive)
 CRM (CDC)      --SFTP-->        v
 SynthRewards   --SFTP-->  synth_raw      12 external text/JSON/Avro tables
 Merch PIM/Price--SFTP-->        |  staging (typing, dedup, masking, late arrivals)
 WMS            --SFTP-->        v
 ERP / Finance  --JDBC-->  synth_stage    14 managed parquet tables
                                 |  core builds (SCD2 dims, facts, sessions, price/promo grid)
                                 v
                           synth_core     13 external parquet tables + 4 views
                                 |  feature jobs                       \
                                 v                                      \  scoring
                           synth_features  7 external parquet + 1 view   \ (churn, propensity,
                                 |  marts (Spark builders + HiveQL)       /  demand forecast)
                                 v                                       /
                           synth_mart     10 managed parquet tables + 2 Impala views --> Impala --> BI / Tableau
                                 |                                                   --> reports (e-mail, SFTP)
                                 |                                                   --> reporting DB (JDBC)
                           synth_audit    4 tables (job log, DQ, reconciliation, ACID SLA log) + 1 view
```

Key design points:

* **Every job is a `SparkJob`** (`src/store_analytics/common/job_base.py`) with literal
  `job_name`, `pipeline`, `input_tables` and `output_tables` class attributes. Tables are never
  spelled out in job code; they come from `Tables.<CONST>` in
  `src/store_analytics/common/table_registry.py`. This is what keeps lineage traceable.
* Reads go through `self.read_table()` / `self.sql`, writes through `self.write_table()`, which
  aligns columns by name, fills missing ones with NULL and does a positional `insertInto` with dynamic
  partition overwrite. Every run writes a row to `synth_audit.job_run_log`
  (`src/store_analytics/common/audit.py`).
* **Runners** under `src/store_analytics/jobs/` (`run_ingestion.py` ... `run_maintenance.py`)
  bind Oozie-facing step names to job classes through `src/store_analytics/jobs/step_registry.py`.
* **Oozie** coordinators and workflows live in `dags/`, shell wrappers in `scripts/`, SQL in `sql/`.
  Everything is deployed under `/apps/synthmart` on HDFS.
* Core and feature tables are **external parquet** under `/data/synthmart/warehouse`
  ([ADR-001](docs/adr/ADR-001-external-parquet-core-tables.md)); product and customer dimensions are
  **SCD type 2** ([ADR-002](docs/adr/ADR-002-scd2-dimension-strategy.md)); marts are served to BI
  through **Impala** ([ADR-003](docs/adr/ADR-003-impala-for-mart-serving.md)).

---

## Repository structure

```
cloudera_store_analytics/
├── src/store_analytics/            Python package (shipped as store_analytics.zip, --py-files)
│   ├── common/                     job template, config, registries, HDFS/Hive/Impala/JDBC helpers, DQ engine
│   ├── ingestion/                  landing-file and JDBC ingestion into synth_raw / synth_stage
│   ├── engineering/
│   │   ├── staging/                synth_raw -> synth_stage jobs (Spark and SQL-driven)
│   │   ├── core/                   dimensions (SCD1/SCD2), facts, sessionization, price/promo bridge
│   │   ├── dedup_engine.py, late_arriving_handler.py, incremental_load_manager.py, compaction_job.py
│   ├── features/                   synth_features jobs, feature definitions, validation, seasonality
│   ├── scoring/                    model registry/loader, churn, propensity, demand forecast, publishing
│   ├── analytics/                  Spark mart builders and analysis exports
│   ├── reporting/                  report jobs (HTML/CSV/XLSX), dashboard export, JDBC publication
│   ├── monitoring/                 DQ runner, reconciliation, SLA, drift, partition health, alerting
│   ├── jobs/                       step registry and the run_*.py entry points
│   ├── legacy/                     frozen pre-3.x code (not scheduled, see known defects)
│   └── version.py
├── sql/
│   ├── ddl/                        000_create_databases + raw/stage/core/features/mart/audit DDL
│   ├── staging/                    7 HiveQL staging loads (DR paths, SQL-driven stages, FX gap fill)
│   ├── marts/                      HiveQL marts, heavy backfill SQL, Impala report queries
│   ├── maintenance/                retention, compaction, MSCK, Impala refresh / stats, dim_date rebuild
│   └── views/                      8 view definitions (6 Hive, 2 Impala)
├── dags/
│   ├── coordinators/               4 Oozie coordinators
│   └── workflows/                  8 Oozie workflows
├── scripts/                        22 shell / Python operational scripts (run_*.sh, deploy, beeline, replay)
├── config/
│   ├── base.yaml                   shared production defaults
│   ├── environments/               dev.yaml, qa.yaml, prod.yaml
│   ├── feeds.yaml, dq_rules.yaml, models.yaml, reports.yaml, heavy_jobs.yaml, sla.yaml
│   ├── spark/                      job_profiles.yaml, spark-defaults.conf
│   ├── logging/                    logging.yaml, log4j.properties
│   ├── oozie/                      job-{daily,hourly,heavy-weekly,maintenance-monthly}.properties
│   └── impala/refresh_tables.txt   REFRESH / INVALIDATE / COMPUTE STATS list
├── tests/                          unit, integration, sql, ops suites + sa_testkit
├── Jupyter_Notebooks/              exploration, engineering, analytics, modeling, ops, backups
├── hdfs_download/                  scrubbed one-day landing extract (2024-01-15) for offline work
├── docs/                           architecture, pipelines, data model, runbook, ADRs ...
├── data_dictionary/                business glossary (+ generated synth_*.md table pages)
├── Makefile, setup.py, setup.cfg, tox.ini, requirements.txt, requirements-dev.txt
```

Package map (main modules):

| Package | Main modules |
|---|---|
| `common` | `job_base` (SparkJob), `table_registry` (Tables), `schema_registry`, `config_loader`, `sql_runner` (SqlRunner), `hdfs_utils`, `hive_utils`, `impala_utils`, `jdbc_utils`, `secrets`, `dq_framework`, `business_rules`, `date_utils` (fiscal calendar), `audit`, `udfs` (`sa_*` UDFs), `spark_session` |
| `ingestion` | `base_ingest` (BaseFileIngestJob), `file_landing_validator`, `feed_registry`, one module per feed family, `jdbc_extracts`, `raw_partition_register`, `ingest_orchestrator` |
| `engineering.staging` | `stage_base` (StageJob, SqlStageJob), `stage_pos_transactions`, `stage_pos_line_items`, `stage_ecom_orders`, `stage_clickstream`, `stage_customer_cdc`, `stage_loyalty`, `stage_product`, `stage_sql_driven`, `stage_promotions`, `stage_returns` |
| `engineering.core` | `dim_date_builder`, `dim_store_builder`, `dim_product_scd2`, `dim_customer_scd2`, `dim_supplier_builder`, `dim_promotion_builder`, `fact_sales_builder`, `fact_returns_builder`, `fact_inventory_builder`, `fact_loyalty_ledger_builder`, `web_sessionization`, `price_promo_bridge`, `scd2_utils`, `surrogate_keys`, `currency_conversion` |
| `features` | `feature_base`, `feature_definitions`, `customer_rfm`, `customer_behavior`, `customer_ltv_history`, `product_demand_features`, `store_performance_features`, `basket_affinity`, `price_elasticity`, `seasonality`, `holiday_calendar`, `feature_validation`, `window_specs` |
| `scoring` | `model_registry`, `model_loader`, `feature_assembler`, `churn_scoring`, `propensity_scoring`, `legacy_mllib_scoring`, `demand_forecast_scoring`, `pandas_udf_scoring`, `champion_challenger`, `score_postprocess`, `score_publisher` |
| `analytics` | `customer_360_builder`, `inventory_health`, `promo_effectiveness`, `market_basket_mart`, `exec_kpi_builder`, `margin_analysis`, `cohort_analysis`, `return_rate_analysis`, `attribution_model`, `store_clustering`, `replenishment_analysis`, `category_performance`, `anomaly_detection`, `statistical_utils` |
| `reporting` | `report_base`, `report_formatter`, `report_distribution`, one module per report, `exec_dashboard_export`, `jdbc_report_publisher` |
| `monitoring` | `dq_runner`, `dq_rules_catalog`, `row_count_reconciler`, `sla_monitor`, `schema_drift_detector`, `partition_health_checker`, `model_drift_monitor`, `job_metrics_collector`, `audit_report`, `alerting`, `yarn_app_monitor` |

---

## Pipelines and processing chains

Each job declares one `pipeline` (values in `PIPELINES`, `common/constants.py`). The eleven business
chains below plus `maintenance` cover the whole platform. Step-by-step descriptions with job
classes, SQL files, tables and Oozie actions are in [docs/pipelines.md](docs/pipelines.md).

| Pipeline | What it produces | Cadence | Main jobs |
|---|---|---|---|
| `reference_data` | stores, products, calendar, FX | daily | `extract_store_master`, `extract_fx_rates`, `stage_product`, `build_dim_store`, `build_dim_product`, `build_dim_date` (on demand) |
| `daily_sales` | sales and returns facts, daily/weekly sales marts | daily | `ingest_pos_*`, `ingest_ecom_orders`, `ingest_returns`, `stage_*`, `build_fact_sales`, `build_fact_returns`, `mart_daily_store_sales.hql`, `mart_weekly_category_performance.hql` |
| `customer_360` | customer dimension, loyalty ledger, customer features, scores, customer 360 | daily | `ingest_customer_master`, `ingest_loyalty_events`, `build_dim_customer`, `build_fact_loyalty_ledger`, `feat_customer_rfm`, `feat_customer_behavior`, `score_churn`, `score_propensity`, `mart_customer_360`, `publish_scores` |
| `customer_ltv` | monthly LTV history, cohort retention export | month end / monthly rebuild | `feat_customer_ltv_history`, `analysis_cohort_analysis` |
| `inventory_replenishment` | inventory fact, demand features and forecast, inventory health | daily / weekly | `ingest_inventory_snapshot`, `ingest_shipments`, `stage_inventory_snapshot`, `stage_shipments`, `build_dim_supplier`, `build_fact_inventory`, `feat_product_demand`, `score_demand_forecast`, `mart_inventory_health`, `analysis_replenishment` |
| `promo_pricing` | price/promo grid, elasticity, promotion effectiveness | daily / weekly | `ingest_price_history`, `ingest_promotions`, `stage_price_history`, `stage_promotions`, `build_dim_promotion`, `build_price_promo_bridge`, `feat_price_elasticity`, `mart_promo_effectiveness` |
| `market_basket` | SKU pair affinity, recommendations, store clusters | fiscal period | `feat_basket_affinity`, `mart_market_basket`, `train_store_clustering` |
| `web_analytics` | clickstream, sessions, attribution | hourly / daily | `ingest_clickstream`, `stage_clickstream`, `build_web_sessions`, `analysis_attribution` |
| `finance_margin` | period margin bridge, return rate analysis | period end / weekly | `mart_margin_summary.hql`, `analysis_margin_analysis`, `analysis_return_rate_analysis`, `report_finance_margin` |
| `exec_kpi` | store period KPIs, executive scorecard | daily / period end | `feat_store_performance`, `mart_exec_kpi`, `report_exec_dashboard`, `report_tableau_refresh` |
| `data_quality` | DQ results, reconciliation, SLA breaches, drift | daily | `dq_checks`, `dq_reconciliation`, `dq_sla`, `dq_schema_drift`, `dq_partition_health`, `dq_freshness`, `dq_model_drift`, `dq_job_metrics`, `dq_audit_report` |
| `maintenance` | compaction, retention, partition registration | monthly / on demand | `maint_compaction`, `register_raw_partitions`, `drop_expired_partitions.hql`, `audit_retention_purge.hql` |

### Nightly processing chain

The daily master coordinator (`dags/coordinators/coord_daily_master.xml`) fires at **02:00 UTC** for
the previous business date once the control `_SUCCESS` markers of the gating feeds exist, and runs
`wf_daily_master`:

```
wf_daily_master
 ├─ wf_ingest_daily           fork: 10 file feeds (run_ingestion.sh, pos_line_items after pos_transactions)
 │                            join -> msck_repair_raw.hql -> JDBC extracts (store_master, fx_rates)
 │                            -> stg_fx_rates_backfill.hql (weekend / holiday FX carry-forward)
 ├─ wf_stage_core_daily       fork: staging sales/digital | customer/merch/supply
 │                            -> returns (Hive TRANSFORM path or Spark, switch useLegacyHiveStaging)
 │                            -> core dimensions -> core facts -> impala_refresh.sh (core tables)
 ├─ wf_features_scoring_daily calendar flags -> RFM + behaviour features [-> weekly demand features]
 │                            [-> period-end store performance] [-> month-end LTV]
 │                            -> churn, propensity, legacy propensity [-> weekly demand forecast,
 │                               champion/challenger] -> publish scores to CRM
 ├─ wf_marts_reporting_daily  mart_daily_store_sales.hql [-> weekly category] [-> margin summary +
 │                            margin bridge] -> Spark marts (customer_360, inventory_health,
 │                            promo_effectiveness, market_basket, exec_kpi) -> reports -> Impala refresh
 └─ run_dq_checks.sh          DQ, reconciliation, SLA, drift, audit report; FAIL + dqBlocking kills the run
```

Clickstream is ingested hourly (`coord_clickstream_hourly`), the heavy backfills run in the weekend
window (`coord_heavy_backfill_weekly`, Saturday 18:00 UTC) and maintenance monthly
(`coord_maintenance_monthly`). See [docs/oozie_scheduling.md](docs/oozie_scheduling.md).

### Feeds

| Feed | Code | Source | Format | Raw table |
|---|---|---|---|---|
| `pos_transactions` | `POS_TXN` | POS StoreLine | `\|` delimited, one file per store | `synth_raw.pos_transactions_raw` |
| `pos_line_items` | `POS_LINE` | POS StoreLine | `\|` delimited, one file per store | `synth_raw.pos_line_items_raw` |
| `ecom_orders` | `ECOM_ORDERS` | web store | JSON lines, nested items | `synth_raw.ecom_orders_raw` |
| `clickstream` | `CLICKSTREAM` | web store collector | JSON lines, hourly | `synth_raw.clickstream_events_raw` |
| `customer_master` | `CUST_CDC` | CRM | `\|` delimited CDC (I/U/D) | `synth_raw.customer_master_raw` |
| `loyalty_events` | `LOYALTY_EVENTS` | SynthRewards | Avro (JSON fallback) | `synth_raw.loyalty_events_raw` |
| `product_catalog` | `PRODUCT_CATALOG` | merchandising PIM | quoted CSV | `synth_raw.product_catalog_raw` |
| `price_history` | `PRICE_CHANGES` | merchandising pricing | `,` delimited | `synth_raw.price_history_raw` |
| `inventory_snapshot` | `WMS_INV_SNAP` | WMS | fixed width, 74 chars | `synth_raw.inventory_snapshot_raw` |
| `shipments` | `SHIPMENTS` | WMS | `,` delimited | `synth_raw.shipments_raw` |
| `promotions` | `PROMOTIONS` | promo planning | JSON lines | `synth_raw.promotions_raw` |
| `returns` | `RETURNS` | POS / returns portal | `\|` delimited | `synth_raw.returns_raw` |

JDBC extracts (`src/store_analytics/ingestion/jdbc_extracts.py`): ERP `dbo.store_master` ->
`synth_stage.stg_store`, finance `fin.daily_fx_rates` -> `synth_stage.stg_fx_rates`, CRM
`CRM.CUSTOMER_MASTER_V` -> raw customer master path (full-refresh fallback for the CDC feed). The ERP
supplier master is read directly by `DimSupplierBuildJob` into `synth_core.dim_supplier`. Landing,
control file and naming rules are in `config/feeds.yaml` and `hdfs_download/README.md`.

---

## Data model summary

**60 tables and 8 views in 6 Hive databases** (registry: `src/store_analytics/common/table_registry.py`,
DDL: `sql/ddl/**`, views: `sql/views/*`). Full per-table grain, keys and partitioning in
[docs/data_model.md](docs/data_model.md).

| Database | Tables | Views | Storage | Partitioning |
|---|---|---|---|---|
| `synth_raw` | 12 | - | EXTERNAL text / JSON / Avro / regex over `/data/synthmart/raw/<feed>` | `ingest_dt` (clickstream + `ingest_hour`, WMS `snapshot_dt`) |
| `synth_stage` | 14 | - | MANAGED parquet | business date per feed; `stg_product`, `stg_promotions`, `stg_store` unpartitioned |
| `synth_core` | 13 | 4 | EXTERNAL parquet `/data/synthmart/warehouse/core` | facts by business date, dimensions unpartitioned |
| `synth_features` | 7 | 1 | EXTERNAL parquet `/data/synthmart/warehouse/features` | snapshot date / week / month / fiscal period |
| `synth_mart` | 10 | 2 | MANAGED parquet (Impala served) | date, week, month, fiscal period, model family |
| `synth_audit` | 4 | 1 | EXTERNAL parquet `/data/synthmart/audit`; `sla_breach_log` managed ORC **ACID** | run / check / business / SLA date |

Highlights:

* `synth_core.dim_product` and `synth_core.dim_customer` are **SCD2** (`scd_hash`,
  `effective_start_ts`, `effective_end_ts`, `is_current`; `dim_customer.is_deleted` soft deletes);
  `dim_store`, `dim_supplier`, `dim_promotion` are SCD1; `dim_date` is static with 4-5-4 attributes.
* Surrogate keys are dense BIGINTs, never reused; `-1` is the unknown member in facts.
* Bucketed tables: `dim_customer` (64 buckets on `loyalty_id`), `customer_rfm_daily` (32 on
  `customer_sk`), `basket_affinity_pairs` (256 on `antecedent_sku`), `sla_breach_log` (4 on `breach_id`).
* Views: `synth_core.v_sales_enriched`, `v_customer_current`, `v_product_current`,
  `v_inventory_position_latest`; `synth_features.v_customer_features_latest`;
  `synth_mart.v_exec_kpi_latest`, `v_store_sales_wow` (Impala dialect); `synth_audit.v_dq_failures_recent`.

Typical daily volumes at production scale (from the DDL headers): 18-22M sales lines, 4.5-5M
transactions, 95M inventory positions, 25M web sessions, 48M SKU x store price/promo rows.

---

## Shared and intermediate datasets

Several tables are written by one chain and consumed by many others. Changing their schema or their
partition semantics ripples through the platform:

| Dataset | Written by | Read by (downstream) |
|---|---|---|
| `synth_core.fact_sales_line` | `FactSalesBuildJob` (also legacy v1 builder, by hand) | `v_sales_enriched`, fact_inventory (trailing units), customer behaviour, product demand, basket affinity, price elasticity, promo effectiveness, return rate, replenishment, exec KPI, heavy SQL |
| `synth_core.fact_sales_txn` | `FactSalesBuildJob` | RFM, LTV history, store performance, champion/challenger, `mart_daily_store_sales.hql`, fact_returns matching |
| `synth_core.bridge_price_promo_daily` | `PricePromoBridgeJob` (weekly rolling window + backfill) | price elasticity, product demand, promo effectiveness (Spark and HQL) |
| `synth_features.store_performance_features` | `StorePerformanceFeaturesJob` | store clusters for basket affinity and price elasticity, store clustering training, exec KPI |
| `synth_features.v_customer_features_latest` | view over RFM, behaviour, LTV | churn / propensity / legacy scoring, customer 360, model drift |
| `synth_mart.customer_model_scores` | churn, propensity and legacy MLlib scoring | customer 360, `publish_scores` (CRM), champion/challenger, model drift, customer insights report |
| `synth_mart.demand_forecast` | `DemandForecastScoringJob` (Saturdays) | inventory health, replenishment analysis, exec KPI (forecast accuracy), model drift |
| `synth_mart.daily_store_sales` | `mart_daily_store_sales.hql` | `v_store_sales_wow`, daily sales report, Impala flash query, exec KPI |
| `synth_mart.margin_summary` | `mart_margin_summary.hql` | margin bridge export, finance margin report, exec KPI |
| `synth_stage.stg_shipments` | `StageShipmentsJob` | inventory health and replenishment analysis directly (there is no core shipments fact) |
| `synth_audit.job_run_log` | `common/audit.py` (every job) | SLA monitor, reconciliation, job metrics, audit report, `scripts/replay_failed_partitions.py` |

Intermediate (non-registered) datasets:

* `synth_features.tmp_ba_*`, `tmp_el_*`, `tmp_pe_*` - scratch tables created and dropped by the heavy
  HiveQL files (`heavy_basket_affinity_history.hql`, `heavy_price_elasticity_backfill.hql`,
  `mart_promo_effectiveness.hql`).
* `/data/synthmart/exports/<name>/<yyyymmdd>/` - report files and analysis exports (`margin_bridge`,
  `cohort_retention`, `attribution`, `customer_360_nba`, `market_basket_recs`, `replenishment_analysis`,
  `return_rate_analysis`, ...). `market_basket_recs/<yyyymmdd>/_PUBLISH_STATUS.json` gates the
  JDBC publication of recommendations.
* `/data/synthmart/models/<model>/<version>/` - model artifacts and manifests; champion/challenger
  evaluations under `models/churn_gbt/evaluations`.
* `/data/synthmart/control/watermarks/<job>.json` and `/data/synthmart/checkpoints/<job>/` -
  incremental watermarks and heavy-backfill resume state.

External outputs: `jdbc:reporting/crm.customer_scores` (score publisher),
`crm.customer_360_extract` and `ecom.product_recommendations` (JDBC report publisher), the executive
dashboard API and the Tableau extract.

---

## Heavy workloads

Workloads that run for many hours at production volume never run on the daily path. They are
described in `config/heavy_jobs.yaml`, executed by `src/store_analytics/jobs/run_heavy_backfill.py`
in restartable chunks and scheduled in the weekend window of the `root.synthmart.heavy` queue
(60 workers x 16 vcores / 128 GB, heavy queue capped at 70 %). Full detail:
[docs/heavy_workloads.md](docs/heavy_workloads.md).

| Workload | Step / SQL | Chunking | Input rows | Runtime (min / typical / max) |
|---|---|---|---|---|
| `basket_affinity_history` | `features.basket_affinity` (Hive alternative `heavy_basket_affinity_history.hql`) | 1 fiscal period | ~20B lines, ~50B candidate pairs | **22 / 26 / 31 h** |
| `customer_ltv_rebuild` | `features.customer_ltv_history` `mode=rebuild` | 12 months | 7.2B txns, 40M x 60 grid | **20 / 23 / 26 h** |
| `web_sessionization_backfill` | `core.web_sessions` `mode=backfill` | 7 days | ~87B events | **20 / 24 / 28 h** |
| `promo_effectiveness_history` | `sql/marts/mart_promo_effectiveness.hql` (`history_mode=true`) | 3 months | ~25B | **18 / 20 / 22 h** |
| `price_elasticity_backfill` | `features.price_elasticity` (Hive alternative `heavy_price_elasticity_backfill.hql`) | 13 weeks | ~87B bridge rows | 14 / 17 / 20 h |
| `price_promo_bridge_backfill` | `core.price_promo_bridge` `mode=backfill` | 1 month | ~87B grid rows | 8 / 9 / 10 h |

The promo/pricing chain (bridge 8-10 h followed by elasticity 14-20 h) also exceeds 20 hours end to
end. Four workloads therefore exceed 20 hours on their own at typical volume.

---

## Cloudera technologies used

| Technology | Where |
|---|---|
| **HDFS** (HA nameservice `nameservice1`) | landing/raw/warehouse/audit layout, `common/hdfs_utils.py`, housekeeping scripts |
| **YARN** queues `root.synthmart.etl`, `heavy`, `reporting` | `config/spark/job_profiles.yaml`, Oozie properties |
| **Spark 2.4** (SPARK2 parcel, PySpark, Spark SQL, pandas UDFs, MLlib for one legacy model) | all jobs; `spark2-submit` via `scripts/spark_submit_wrapper.sh` |
| **Hive 2.1** (metastore, HiveServer2 / beeline, Hive-on-Spark for some HQL, MR for DR files) | DDL, `sql/staging`, `sql/marts`, `scripts/beeline_runner.sh` |
| Hive SerDes: LazySimple, hcatalog `JsonSerDe`, `OpenCSVSerde`, `RegexSerDe`, `AvroSerDe` | raw layer DDL |
| Hive **ACID** (ORC, transactional) | `synth_audit.sla_breach_log`, written through beeline |
| Hive `TRANSFORM` streaming + custom UDF jar (`synth-hive-udfs-1.8.2.jar`) | `stg_returns_load.hql` + `scripts/normalize_return_reason.py`; heavy HQL |
| **Impala 3.2** (REFRESH / INVALIDATE METADATA, incremental stats, HDFS caching, Impala views) | `scripts/impala_refresh.sh`, `config/impala/refresh_tables.txt`, `sql/maintenance/*impala*.sql`, `sql/marts/impala_*.sql` |
| **Oozie** (coordinators, workflows, sub-workflows, spark / hive2 / shell / email actions, SLA) | `dags/`, `config/oozie/*.properties`, `scripts/deploy_oozie.sh` |
| **Kerberos** (keytab, `svc_synthmart`) | `scripts/kinit_service_account.sh`, `config/base.yaml` |
| Hadoop credential provider (jceks) | `/apps/synthmart/secrets/synthmart.jceks`, `common/secrets.py` |
| Sentry (grants managed outside this repository) | referenced in DDL headers |
| Anaconda parcel (Python 3.6), pyarrow 0.15 with `ARROW_PRE_0_15_IPC_FORMAT` | `requirements.txt`, `config/base.yaml` |

---

## Configuration

Configuration is YAML, merged by `src/store_analytics/common/config_loader.py` in this order (later
wins): `config/base.yaml` -> domain files (`feeds.yaml`, `dq_rules.yaml`, `models.yaml`,
`reports.yaml`, `heavy_jobs.yaml`, `sla.yaml`, `spark/job_profiles.yaml`) ->
`config/environments/<env>.yaml` -> job overrides -> `SA_CONF__<section>__<key>` environment
variables. `base.yaml` carries the production defaults; `dev.yaml` and `qa.yaml` override hosts,
queues and sizes.

Secrets never live in configuration: only aliases (`password_alias: erp.db.password`) that
`common/secrets.py` resolves from the Hadoop credential store at runtime. Environment variables used
by the tooling: `SA_ENV`, `SA_CONFIG_DIR`, `SA_SQL_ROOT`, `SA_SKIP_SPARK_TESTS`.

Business parameters worth knowing (`business:` section): `comparable_store_min_periods: 13`,
`churn_inactivity_days: 120`, `rfm_lookback_days: 365`, `late_arrival_window_days: 7`,
`session_timeout_minutes: 30`, `return_match_lookback_days: 90`, regional `tax_rates` and the
executive `kpi_targets` (net sales growth 3.5 %, gross margin 31 %, stock-out rate 4 %, loyalty
penetration 62 %, forecast MAPE 28 %, promo ROI 1.25, return rate 6.5 %).

---

## Running jobs

On the edge node the checkout lives in `/opt/synthmart/store_analytics`; the scripts source
`scripts/env_setup.sh` and obtain a Kerberos ticket with `scripts/kinit_service_account.sh`.

```bash
# one feed, one business date
scripts/run_ingestion.sh pos_transactions 2024-01-15

# staging and core
scripts/run_stage_core.sh staging:all 2024-01-15
scripts/run_stage_core.sh core:fact_sales,fact_returns 2024-01-15
scripts/run_stage_core.sh build_fact_sales 2024-01-10 --end-date 2024-01-15   # replay window

# features, scoring, marts, reports, DQ
scripts/run_features.sh --steps customer_rfm,customer_behavior --run-date 2024-01-15
scripts/run_scoring.sh --steps churn,propensity,publish_scores --run-date 2024-01-15
scripts/run_marts.sh --steps exec_kpi --run-date 2024-01-15
scripts/run_marts.sh --sql marts/mart_margin_summary.hql --run-date 2024-02-03
scripts/run_reports.sh 2024-01-15 --steps daily_sales
scripts/run_dq_checks.sh 2024-01-15 --steps all --report-only

# heavy backfill (plan first, then run or resume)
scripts/run_heavy_backfill.sh --job basket_affinity_history --start 2021-01-31 --end 2024-02-03 --plan
scripts/run_heavy_backfill.sh --job basket_affinity_history --start 2021-01-31 --end 2024-02-03 --resume
```

The runners can also be called directly (`spark2-submit ... run_core_build.py --env prod --run-date
2024-01-15 --step fact_sales`) or through the `sa-run-*` console scripts declared in `setup.py`.
Runner exit codes: 0 success / partial / skipped, 1 a step failed, 2 configuration or usage error.

Build and deployment:

```bash
make package          # dist/store_analytics.zip (byte-compile check skips the Python-2-only modules)
make deploy-dev       # scripts/deploy_artifacts.sh --env dev --zip dist/store_analytics.zip
make oozie-deploy SA_ENV=dev   # scripts/deploy_oozie.sh --env dev
```

QA and production deployments run from the Jenkins pipeline, never from laptops. Operational
procedures (reruns, backfills, replays, common failures) are in
[docs/operations_runbook.md](docs/operations_runbook.md).

---

## Running the tests offline

The test suite needs no cluster: no Hive metastore, HDFS, YARN, JDBC, SMTP or network. External
systems are replaced by fakes from `tests/sa_testkit`, and Spark tests share one local
`SparkSession`. Details: [docs/testing.md](docs/testing.md).

### Setup

```bash
cd cloudera_store_analytics
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
```

`requirements-dev.txt` pins the versions of the cluster parcel (Python 3.6, `pyspark==2.4.8`,
`pytest==4.6.11`); this is what CI uses (`tox -e py36,lint` on the build agent with Java 8). On a
laptop with a newer interpreter, install a current `pyspark` (plus `pytest`, `PyYAML`, `pandas`,
`pyarrow`, `requests`, `openpyxl`) and a Java runtime it supports instead of the pinned versions; the
suite is written to run on both.

### Running

```bash
make test                         # everything: pytest tests
make test-unit                    # SA_SKIP_SPARK_TESTS=1, -m "not spark and not integration"
pytest -m "not spark"             # pure-Python tests only, no Java / SparkSession needed
pytest -m spark                   # Spark tests only
pytest tests/integration          # chained module tests over small sample frames
pytest tests/sql tests/ops        # SQL files, Oozie XML and shell script checks
SA_SKIP_SPARK_TESTS=1 pytest      # skip every test that asks for the spark fixture
```

### How Spark 2.4 behaviour is kept on a newer local PySpark

`tests/conftest.py` builds a `local[2]` session with an in-memory catalog and settings that make
newer Spark releases behave like the CDH Spark 2.4 runtime: ANSI mode off,
`spark.sql.legacy.timeParserPolicy=LEGACY`, `spark.sql.storeAssignmentPolicy=LEGACY`,
`spark.sql.mapKeyDedupPolicy=LAST_WIN`, adaptive execution off, dynamic partition overwrite, legacy
statistical aggregates and `sizeOfNull`, CORRECTED parquet datetime rebasing, UTC everywhere.
Settings unknown to the running PySpark are skipped one by one. The fixture also removes
`ARROW_PRE_0_15_IPC_FORMAT` (a cluster-only setting that newer PySpark rejects) and exports
`src/` and `tests/` on `PYTHONPATH` for the Python workers so UDF tests work. Tests are skipped,
not failed, when PySpark or Java is missing.

The `job_config` fixture loads the dev configuration with audit, Impala refresh, alerting and metrics
switched off; `run_date` is 2024-01-15; `fake_hdfs` and `no_subprocess` keep tests from touching
anything outside the process.

Suite size at 3.14.2: about 140 test modules and 1,700 test functions (unit, integration, sql, ops).
The Python-2-only legacy modules are never imported by tests.

---

## Notebooks and sample data

`Jupyter_Notebooks/` holds the team's analysis and design notebooks (PySpark2 kernel on the edge
node, `sys.path` pointing at the checkout). They import functions from the package, so renaming a
public function used there is a breaking change:

| Folder | Content |
|---|---|
| `exploration/` | `01_pos_transactions_profiling` ... `10_promotions_calendar_review`: one profiling notebook per feed |
| `engineering/` | design notes: SCD2 for `dim_customer`, fact sales prototype, dedup strategies, late arrivals, FX reconciliation, Hive vs Spark staging parity, small files, price/promo bridge, sessionization, schema drift investigation |
| `analytics/` | RFM segmentation, promo uplift deep dive, price elasticity, basket affinity, store clustering, category performance, cohort retention, margin bridge, inventory health, multi-touch attribution |
| `modeling/` | churn model training v3/v4, feature importance, propensity, demand forecast experiment, LTV calibration, champion/challenger, model drift review |
| `ops/` | DQ failure triage, pipeline runtime review, basket affinity heavy job tuning |
| `backups/` | old copies kept for history - not runnable, see known defect D8 |

Analysis notebooks are committed with their outputs (the results are what reviewers look at);
`nbstripout` is in `requirements-dev.txt` for scratch work. Functions the notebooks call include
`customer_rfm.compute_rfm_metrics` / `assign_rfm_segments`, `promo_effectiveness.estimate_baseline`,
`price_elasticity.fit_log_log_elasticity`, `basket_affinity.generate_pairs`,
`store_clustering.assign_store_clusters`, `demand_forecast_scoring.forecast_group`,
`champion_challenger.auc_score` and `feature_validation.population_stability_index`.

`hdfs_download/` is a scrubbed one-day extract (business date 2024-01-15) laid out like HDFS:
`landing/<feed>/20240115/` with one sample file per feed, `control/` with the control records of the
three feeds that ship them, `reference/` with CSV dumps of the ERP and finance JDBC extracts and
`schemas/loyalty_event.avsc`. The files deliberately keep the defects the pipeline must survive
(re-sent receipts, a truncated JSON line, a crawler user agent, an out-of-order CDC update, a fixed-width
DC row, ...); `hdfs_download/README.md` lists them. Use it for parser checks and local smoke runs
(`--param landing_root=hdfs_download/landing`, `validate_landing_files.py --local-root hdfs_download`).
Unit tests do not depend on it.

---

## Development workflow

1. Branch from `main`, one Jira ticket per branch (`RDE-1234-short-description`).
2. Keep the job contract: literal `job_name` / `pipeline` / `input_tables` / `output_tables`, tables
   only through `Tables.<CONST>`, reads and writes through the `SparkJob` helpers.
3. Stay on the cluster API level: Python 3.6 syntax and Spark 2.4 APIs only (no `DataFrame.transform`,
   `F.percentile_approx`, `mapInPandas`, type-hinted pandas UDFs, dataclasses, walrus).
4. Schema changes: append columns at the end of the DDL (Spark writes positionally), update
   `schema_registry.py` / `table_registry.py`, `config/impala/refresh_tables.txt` if the table is
   served, and `config/dq_rules.yaml` where it makes sense. `tests/sql` will tell you what you missed.
5. New SQL files need the standard header (purpose, sources, target, `${hivevar:...}` parameters,
   usage, change history).
6. Run `make lint`, `make test` (or at least `pytest -m "not spark"` plus the affected Spark modules)
   and `make compile-check` before opening the PR.
7. PR review by a code owner of every touched path ([CODEOWNERS](CODEOWNERS), RDE-310). Releases
   are tagged from `main` by the Jenkins release pipeline, which builds `store_analytics.zip`, deploys
   to qa, and after sign-off to prod (CAB ticket). Update [CHANGELOG.md](CHANGELOG.md) and
   `src/store_analytics/version.py` in the release PR.

---

## Metadata artifacts

Next to the code the repository carries generated, machine-readable descriptions of itself. They
are regenerated from the sources and must not be edited by hand:

| File | Content |
|---|---|
| `synthetic_table_catalog.csv` | every registered table and view: layer, storage, partitioning, bucketing, location, writers |
| `synthetic_lineage.csv` | table-level lineage edges (job -> table, table -> job, SQL file -> table) |
| `fixture_manifest.csv` | sample files under `hdfs_download/` and test fixtures with their purpose |
| `dependency_inventory.json` | inventory of jobs, SQL files, workflows, scripts and their dependencies |
| `dependency_graph.dot` | Graphviz graph of the same dependencies |
| `expected_findings.json` | reference list of known code-level findings, used when assessing tooling against this repository |
| `data_dictionary/synth_*.md` | one page per database / table with columns and descriptions |
| `data_dictionary/business_glossary.md` | business terms (hand written) |

---

## Known defects and legacy code

The repository is six years old and carries code that is kept for audit and reconciliation reasons.
The items below are **known and intentionally left in place**; they are documented in detail in
[docs/known_defects_and_legacy.md](docs/known_defects_and_legacy.md). Do not "fix" them as a drive-by:
several are referenced by Finance reconciliations or the DR runbook.

| # | Location | Issue |
|---|---|---|
| D1 | `src/store_analytics/legacy/broken_inventory_job.py` | Half-converted 2.x job; does not compile (unbalanced parenthesis, `SyntaxError`). Never imported or scheduled. |
| D2 | `src/store_analytics/legacy/old_sales_aggregator.py` | **Python 2 only** (print statements); writes the decommissioned `synth_mart.daily_store_sales_v1`. |
| D3 | `src/store_analytics/legacy/legacy_report_mailer.py` | **Python 2 only** (`StringIO`, `email.MIMEMultipart`, `0L` literals); reads `daily_store_sales_v1`; still contains an inline SMTP credential placeholder. |
| D4 | `src/store_analytics/ingestion/legacy_ftp_pull.py` | **Python 2 only** (`urllib2`, print statements, `except IOError, e`); cron script on the old edge node with an inline FTP credential placeholder. |
| D5 | `src/store_analytics/legacy/hive_context_etl.py` | Imports `store_analytics.common.legacy_helpers`, which was removed in 2.x - the fact_returns DR script fails at import. |
| D6 | `dags/workflows/wf_maintenance_monthly.xml` | Last action calls `scripts/purge_old_snapshots.sh`, which no longer exists - the monthly workflow ends in the error path. |
| D7 | `sql/maintenance/drop_expired_partitions.hql` | Still drops partitions of the retired `synth_stage.stg_clickstream_events_old`. |
| D8 | `Jupyter_Notebooks/backups/` | Stale backup notebooks: `rfm_segmentation_analysis-Copy1.ipynb` imports the removed `store_analytics.features.old_rfm`; `churn_model_training_v1_backup_2019.ipynb` needs the retired Python 2.7 kernel. |

**Python-2-only files** (excluded from flake8, pylint, coverage and `make compile-check` through
`PY2_ONLY` in the Makefile and `setup.cfg`): `legacy/old_sales_aggregator.py`,
`legacy/legacy_report_mailer.py`, `ingestion/legacy_ftp_pull.py`. `legacy/broken_inventory_job.py`
is excluded the same way because it does not parse.

Other tech debt worth knowing about:

* Three staging feeds (POS headers, POS lines, returns) have both a Spark job and a HiveQL load; rule
  changes must be made twice until RDE-1720 retires the HQL files.
* `mart_customer_360.hql` (legacy Hive backfill) duplicates the segment / next-best-action rules of
  `Customer360BuildJob` and has drifted before.
* The incremental Spark promo effectiveness and the HQL history mode use different baselines
  (RDE-2374).
* `stg_shipments` is read directly by marts (layer skip); there is no core shipments fact.
* `dim_customer` is declared bucketed in Hive, but Spark 2.4 cannot write Hive buckets; sorted-merge
  bucket joins must stay off for it.
* `legacy/v1_fact_sales_builder.py` can overwrite `fact_sales_line` partitions when run by hand
  (Finance FY2021 restatements only).

---

## Synthetic data notice

This repository is **synthetic test data**, built to look like the code base of a mid-size retail
analytics team so that migration and code-analysis tooling can be exercised against something
realistic.

* **SynthMart Retail Group is fictional.** So are SynthRewards, every store, product, supplier and
  customer, the engineer initials in change-history comments, and every team named in
  [CODEOWNERS](CODEOWNERS).
* **No real data.** All sample files (`hdfs_download/`), test rows (`tests/sa_testkit/sample_rows.py`)
  and notebook outputs are generated. Customer names are invented; hashes are of invented values.
* **No real infrastructure.** Hosts use the reserved `*.example` domain (`*.synthmart.example`), there
  are no IP addresses, and every credential is a `CHANGE_ME` placeholder or an alias name.
* **Safe offline.** Nothing in the test suite connects to a network service; HDFS, Hive, Impala,
  JDBC, SMTP, HTTP and subprocess calls are faked or blocked.
* Ticket numbers (RDE-xxxx, FIN-xxxx), dates and runtime figures are illustrative.
* The known defects listed above are part of the scenario and are left in place deliberately.

---

## Further documentation

| Document | Topic |
|---|---|
| [docs/architecture.md](docs/architecture.md) | components, HDFS layout, deployment to `/apps/synthmart` |
| [docs/pipelines.md](docs/pipelines.md) | the eleven processing chains step by step |
| [docs/data_model.md](docs/data_model.md) | every table: grain, keys, partitioning, SCD2, bucketing, ACID |
| [docs/heavy_workloads.md](docs/heavy_workloads.md) | the multi-hour backfills, chunking, tuning, runtimes |
| [docs/operations_runbook.md](docs/operations_runbook.md) | daily operations, reruns, backfills, replays, common failures |
| [docs/oozie_scheduling.md](docs/oozie_scheduling.md) | coordinators, workflows, job properties |
| [docs/known_defects_and_legacy.md](docs/known_defects_and_legacy.md) | defects, Python-2-only files, legacy code |
| [docs/testing.md](docs/testing.md) | test layout, `sa_testkit`, markers, Spark 2.4 emulation |
| [docs/adr/](docs/adr/) | architecture decision records ADR-001 .. ADR-003 |
| [data_dictionary/business_glossary.md](data_dictionary/business_glossary.md) | business terms |
| [hdfs_download/README.md](hdfs_download/README.md) | sample extract, control files, data quirks |
