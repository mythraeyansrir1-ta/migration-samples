# Data flow

Daily flow for business date `D` (all times are illustrative):

1. **Landing** - files arrive under `/data/landing/<source>/load_date=D/` with a `_SUCCESS` marker.
   Merchants and branches are pulled from the (fictional) operations database by
   `ingestion/jdbc_extract_ops_db.py` into `/data/landing/merchants` and `/data/landing/branches`.
2. **Register** - `ingestion/partition_registrar.py` (or `sql/maintenance/msck_repair_raw.hql`) adds
   the new partitions to the `synth_raw` external tables.
3. **Stage** - Python ingestors type, validate and de-duplicate accounts, customers, transactions,
   applications, interactions and bureau scores into `synth_stage`. Products, merchants and FX rates
   are staged by HiveQL (`sql/staging/stg_products_load.hql`, `stg_merchants_load.hql`,
   `stg_fx_rates_load.hql`). Rejected rows go to `synth_stage.rejected_records`.
4. **Core** - `data_engineering/run_core_build.py` builds dimensions (`dim_customer` and `dim_account`
   are type-2), then facts (`fact_transaction`, `fact_application`, `fact_interaction`), then snapshots
   (`snap_account_daily`, month-end `snap_customer_monthly`) and `bridge_customer_account`.
5. **Features** - `features/run_feature_build.py` writes the five feature tables and then
   `feat_store_wide`; `synth_features.vw_latest_features` exposes the newest slice.
6. **Scoring** - `scoring/run_scoring.py` scores `feat_store_wide` into `synth_features.model_scores`.
7. **Marts** - `analytics/run_marts.py` builds the Python marts; `sql/marts/` covers
   `agg_monthly_product_perf` (Impala) and `application_funnel` (Hive). Impala metadata is refreshed.
8. **Monitoring and reports** - DQ results, drift metrics and the job log land in `synth_audit`;
   `reporting/` produces CSV exports under `/data/curated/exports/`.

Lineage per file is listed in [`synthetic_lineage.csv`](../synthetic_lineage.csv).

```
landing --> synth_raw --> synth_stage --> synth_core --> synth_features --> synth_mart --> exports
                               |              |               |                 |
                               +--------------+------> synth_audit <-------------+
```
