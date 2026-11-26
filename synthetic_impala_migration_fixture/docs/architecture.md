# Architecture

`synthmart` is a fictional batch data mart on a CDH 6-style cluster: HDFS for storage, Hive
metastore for table definitions, Spark 2.4 (PySpark) for transformation, Impala for interactive
reporting and Oozie for scheduling. All names, hosts and data in this repository are synthetic.

## Layers

| layer | Hive database | written by | storage |
|---|---|---|---|
| landing | `synth_raw` | upstream deliveries, `ingestion/jdbc_extract_ops_db.py` | text / JSON / CSV / Avro / Parquet, external |
| staging | `synth_stage` | `src/synthmart/ingestion/ingest_*.py`, `sql/staging/*.hql` | Parquet (ORC for products) |
| core | `synth_core` | `src/synthmart/data_engineering/build_*.py` | ORC (bucketed SCD2 dims) and Parquet |
| features | `synth_features` | `src/synthmart/features/`, `src/synthmart/scoring/` | Parquet under `/user/analytics/features` |
| marts | `synth_mart` | `src/synthmart/analytics/`, `sql/marts/*_impala.sql` | Parquet, queried through Impala |
| audit | `synth_audit` | `common/audit.py`, `monitoring/`, `data_engineering/reconciliation.py` | text, Parquet, one ACID ORC table |

The full table list with columns, partitions and HDFS locations is in
[`synthetic_table_catalog.csv`](../synthetic_table_catalog.csv) and [`data_dictionary/`](../data_dictionary/README.md).

## Code layout

```
src/synthmart/common/          shared helpers (Spark session, Hive/Impala/HDFS/JDBC, config, audit)
src/synthmart/ingestion/       landing -> synth_stage
src/synthmart/data_engineering/ synth_stage -> synth_core
src/synthmart/features/        synth_core -> synth_features
src/synthmart/scoring/         model training and batch scoring
src/synthmart/analytics/       synth_core/features -> synth_mart
src/synthmart/monitoring/      job, data-quality and drift monitoring
src/synthmart/reporting/       exports and report packs
src/synthmart/legacy/          Python 2 era jobs kept for reference (not packaged)
sql/                           ddl, views, staging, marts, maintenance
dags/                          Oozie workflows, coordinators and the bundle
scripts/                       spark-submit wrappers and operational checks
config/                        job.properties, spark-defaults.conf, log4j, env files
```

## Job contract

Every Spark job module declares `JOB_NAME`, `INPUTS` and `OUTPUTS` at module level, implements
`run(spark, run_date, dry_run=False)` and is started through `common.job_base.run_job`, which
parses `--run-date/--env/--batch-id/--dry-run` and records the run in `synth_audit.job_run_log`.
Writes use `common.hive_utils.insert_overwrite`, which reorders columns to the catalog and performs
a dynamic-partition `INSERT OVERWRITE`.

## Known platform couplings

- `synth_audit.batch_control` is a Hive ACID table. Spark 2.4 cannot write it, so
  `ingestion/batch_control_client.py` generates HiveQL `MERGE` statements executed through beeline.
- Impala does not see Spark writes until `REFRESH` / `INVALIDATE METADATA`; the marts workflow runs
  `sql/maintenance/refresh_marts_impala.sql` and `compute_stats_marts_impala.sql` after each load.
- Several modules use RDD APIs, `HiveContext`, `OneHotEncoderEstimator` and `pandas_udf` with
  `PandasUDFType`, all of which are Spark 2.x idioms.
