# synthmart_dm

SynthMart data mart: the PySpark jobs that build the customer data mart on the Cloudera cluster,
train and score the attrition, channel-preference and retention models, and load the results into the
IQ application database (SQL Server).

> **Fixture notice.** This repository is a fully synthetic test fixture. Every table, column, host,
> team handle, credential and data row in it is made up. Hosts end in `.invalid`, every credential
> is a `CHANGE_ME` placeholder, and nothing in it connects anywhere: shell and JDBC calls only print
> unless `DRY_RUN=0` is set explicitly.

## Overview

```
SYNTH_RAW  (landing feeds)
   -> data_engineering   stage_loads, core_dims, daily_balances, monthly_rollups     -> SYNTH_STAGE, SYNTH_CORE
   -> features           credit, deposit, revenue, txn_behavior, customer_360, ...   -> SYNTH_FEATURES + parquet
   -> channel_model_*    commercial / consumer channel preference                    -> SYNTH_FEATURES, SYNTH_MART
   -> ml_model           model input, delta features, training, scoring, SHAP        -> SYNTH_MART, SYNTH_AUDIT
   -> next_best_solution / insights / greenprint_extraction                          -> SYNTH_MART
   -> iq_pipelines       load to SQL Server dbo.IQ_* + merge procs
   -> monitoring         job runs, row counts, freshness                             -> SYNTH_AUDIT

retention_model (separate chain, monthly):
   SYNTH_FEAT.deposit_txn (~48 bn rows) + SYNTH_CORE.account_fact_profit (~31 bn rows)
   + core / Oracle mirror / mainframe reference / deposit / loan / digital / call-centre / Kudu snapshot dims
   -> features (13 builders) -> delta features -> impute -> RandomForest + SHAP
   -> SYNTH_MART.cust_retention_scoring (final), cust_retention_score_shap, cust_retention_score (daily copy)
```

The retention chain is documented in `src/synthmart/retention_model/RETENTION_PIPELINE.md`: training
stages, the join logic and the `/tables/SYNTH_MART/RETAIN/...` parquet outputs.

The tables, columns and partitions are listed in `synthetic_table_catalog.csv` (also rendered as
`DATA_DICTIONARY.md`). Feature areas are also written as parquet under
`/tables/SYNTH_MART/<AREA>/FD_<AREA>_<run_date>/<period>.parquet`.

## Layout

| path | what |
|---|---|
| `src/synthmart/` | job packages (one `main(spark, ...)` per job module) |
| `src/sparkprofile/` | `generate_spark_instance(total_memory, total_vcpu)` - SparkSession with Hive support |
| `src/lakeio/` | config, catalog schemas, Hive/parquet writers (`IO`), schema yml helpers, file-system copies, vault stub |
| `src/hive_apply/` | `apply_hive` registers table schemas before a job writes (prints only); `orchestrator.get_datalake_env` |
| `config/schemas/` | table DDL per database as yml (generated from the catalog, applied by `apply_hive`) |
| `sql/` | Hive DML backfills, Impala views, maintenance and UDF scripts, SQL Server merge procedures |
| `scripts/` | shell wrappers (run a module, submit to YARN, Impala refresh, HDFS checks) |
| `dags/` | Airflow DAGs that run training / scoring / IQ load and the retention scoring through Livy |
| `config/` | `env.sh`, per-environment yaml, model and job configs |
| `tests/` | pytest suite (local SparkSession) |
| `Jupyter_Notebooks/` | model development and EDA notebooks (not part of the pipeline) |
| `models/` | committed sklearn baseline pickles |
| `legacy/` | old HiveContext loaders, Python 2, kept for reference - excluded from packaging |
| `*.py` at the root | one-off validation / diagnostic scripts (reasonableness tests, e2e compare, PSI, ...) |

## Running jobs

Set up the environment first (edge node or laptop with a local Spark):

```bash
source config/env.sh          # SQL_ENVIRONMENT, DRY_RUN=1, PYTHONPATH=src, run date
make dev                      # editable install + dev requirements
```

### Make

```bash
make lint
make test                     # pytest --cov=src/synthmart
make zip                      # dist/synthmart.zip for the Livy pyFiles
make publish                  # echo only unless DRY_RUN=0
```

### One module

```bash
scripts/run_job.sh synthmart.features.credit_features 2025-07-27
scripts/spark_submit_job.sh features/credit_features 2025-07-27      # YARN cluster mode
scripts/run_iq_pipelines.sh --env dev
```

Every job module can also be run directly, e.g. `python -m synthmart.iq_pipelines.run_rm_book`.

### Monthly model refresh (Livy DAG)

`dags/synthmart_livy_dag.py` runs on the 2nd of each month after the month-end features:
`train_model` (`synthmart/training.py`) -> `score_model` / `score_shap` (`synthmart/scoring.py`)
-> `load_iq` (`iq_pipelines/run_all_iq.py`). Sizing comes from the DAG params (`total_memory`,
`total_vcpu`).

### Validation scripts at the root

| script | use |
|---|---|
| `r2_style_reasonableness_test.py` | current vs prior run: R2, deciles, segments, lift, plots to `output/plots` |
| `e2e_test_migration.py` | old vs rebuilt pipeline outputs: counts, schema, sums, keyed diff |
| `missing_data_assessment.py` | null / blank / sentinel profile per table and column |
| `population_stability.py` | PSI / CSI between two MODEL_INPUT periods (pandas) |
| `schema_column_retest.py` | live Hive schemas vs the catalog and `config/schemas` |
| `find_schema_dependencies.py` | static scan of `src/` for table references (no Spark) |
| `fix_validation_check.py` | duplicate-customer fix on `mart_customer_summary` |
| `diagnostic_funnel.py` | customer funnel RAW -> MART for one segment |

## Configuration

* `config/<env>.yaml` overrides the defaults in `lakeio.get_config` (hosts, databases, vault folder).
* `config/model_config.yaml`, `config/features.yml`, `config/channel_*.yml` hold model and feature settings.
* `spark-defaults.conf` and `log4j.properties` are what the edge node uses.
* Passwords come from `lakeio.vault.get_secret` (placeholder in this repo).

## Versioning

`VERSION` holds the package version, `MODEL_NAME` the production model name. Changes are listed in
`releasenotes.txt`.

## Owners

See `CODEOWNERS`.
