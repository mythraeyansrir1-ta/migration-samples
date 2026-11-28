# Architecture

Owner: Retail Data Engineering · Last reviewed for release 3.14 · Related: [pipelines.md](pipelines.md),
[data_model.md](data_model.md), [oozie_scheduling.md](oozie_scheduling.md), ADR-001 .. ADR-003.

This page describes how the Retail Analytics Data Mart is put together: which components exist, how
they talk to the Cloudera services, where data lives on HDFS and how a release reaches the cluster.

## 1. Context

```
                 +-----------------------------------------------------------------------------+
 upstream        |                         cdh-prod (CDH 6.3, 60 workers)                       |      consumers
 --------        |                                                                             |      ---------
 POS StoreLine --+--SFTP--> /data/synthmart/landing ---+                                        |
 Web store     --+--SFTP-->   (+ control/ .ctl,        |  Oozie coordinators (dags/)            |
 CRM CDC       --+--SFTP-->     _SUCCESS markers)      |   daily 02:00 UTC / hourly / weekly /  |
 SynthRewards  --+--SFTP-->                            |   monthly                              |
 Merch PIM     --+--SFTP-->                            v                                        |
 WMS           --+--SFTP-->            YARN: spark2-submit (PySpark 2.4, store_analytics.zip)   |
 Vendor FTP    --+--cron (edge01, legacy)              |   hive2 actions (beeline, HiveQL)      |
 ERP / Finance --+--JDBC (Spark JDBC reads) ---------->|   shell actions (scripts/*.sh)         |
 CRM (full)    --+--JDBC ----------------------------->|                                        |
                 |                                     v                                        |
                 |        Hive metastore (hms01/02) + HDFS warehouse (/data/synthmart/...)       |
                 |          synth_raw -> synth_stage -> synth_core -> synth_features -> synth_mart|
                 |                                                   \-> synth_audit            |
                 |                                     |                                        |
                 |                       Impala (impalad-lb, pool root.synthmart.reporting) ----+--> Tableau, BI tools
                 +-------------------------------------+---------------------------------------+
                                                       |
                         reports (HTML/CSV/XLSX) ------+--> e-mail (smtp-relay), partner SFTP
                         JDBC publication -------------+--> reporting DB (crm.*, ecom.*)
                         dashboard export -------------+--> dash-api, Tableau extract refresh
                         alerts -----------------------+--> e-mail, PagerDuty, chat webhook
```

## 2. Components

```mermaid
flowchart LR
    subgraph Scheduling
        COORD[coord_* coordinators] --> WF[wf_* workflows]
    end
    subgraph Edge["Edge node /opt/synthmart/store_analytics"]
        SH[scripts/*.sh] --> WRAP[spark_submit_wrapper.sh]
        SH --> BL[beeline_runner.sh]
        SH --> IMP[impala_refresh.sh]
    end
    subgraph Package["store_analytics (Python package)"]
        RUN[jobs/run_*.py] --> REG[jobs/step_registry.py]
        REG --> JOBS[job classes: ingestion / engineering / features / scoring / analytics / reporting / monitoring]
        JOBS --> BASE[common/job_base.py SparkJob]
        BASE --> TR[common/table_registry.py Tables]
        BASE --> AUD[common/audit.py]
        BASE --> SQLR[common/sql_runner.py SqlRunner]
        BASE --> CFG[common/config_loader.py]
    end
    WF -->|spark action| RUN
    WF -->|shell action| SH
    WF -->|hive2 action| HQL[sql/**/*.hql]
    WRAP --> RUN
    BL --> HQL
    JOBS --> HIVE[(Hive metastore / HDFS)]
    HQL --> HIVE
    IMP --> IMPALA[(Impala)]
    HIVE --> IMPALA
    AUD --> HIVE
```

| Component | Location | Responsibility |
|---|---|---|
| Job template | `src/store_analytics/common/job_base.py` (`SparkJob`) | parameters, run date, `read_table` / `write_table`, audit record, metrics, `skip()`, `run_sql_file()`; `run()` never raises unless `raise_on_failure=True` |
| Registries | `common/table_registry.py` (`Tables`, `TABLE_METADATA`), `common/schema_registry.py`, `common/path_registry.py` (`HdfsPaths`) | single source of table names, physical metadata, schemas and HDFS paths |
| Configuration | `common/config_loader.py`, `config/` | YAML merge, environment overrides, `SA_CONF__*` variables |
| SQL execution | `common/sql_runner.py` (`SqlRunner`), `scripts/beeline_runner.sh` | run `sql/` files in Spark with default hivevars, or through beeline for Hive-only syntax |
| Step registry and runners | `src/store_analytics/jobs/` | map `--step` names to classes, size one SparkSession per invocation, exit codes for Oozie |
| Ingestion | `src/store_analytics/ingestion/` | landing validation (control file, MD5, counts), reject handling, raw partition publish, archive, `_INGEST_STATS.json`; JDBC extracts |
| Engineering | `src/store_analytics/engineering/` | staging, dedup, late arrivals, incremental watermarks, SCD2 dimensions, facts, sessionization, price/promo grid, compaction |
| Features / scoring / analytics | `features/`, `scoring/`, `analytics/` | feature tables, batch scoring, mart builders and analysis exports |
| Reporting | `src/store_analytics/reporting/` | report files, distribution (e-mail, SFTP), dashboard API, Tableau refresh, JDBC publication |
| Monitoring | `src/store_analytics/monitoring/` | DQ engine runs, reconciliation, SLA breaches (ACID), drift, partition health, alerting, YARN application checks |
| Oozie | `dags/coordinators`, `dags/workflows`, `config/oozie` | schedules and orchestration |
| Operations scripts | `scripts/` | wrappers, deployment, Kerberos, Impala metadata, housekeeping, replays |

### 2.1 Anatomy of a job

```python
class FactSalesBuildJob(SparkJob):
    job_name = "build_fact_sales"
    pipeline = "daily_sales"
    input_tables = (Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.STG_ECOM_ORDERS,
                    Tables.DIM_STORE, Tables.DIM_PRODUCT, Tables.DIM_CUSTOMER, Tables.DIM_PROMOTION,
                    Tables.DIM_DATE, Tables.STG_FX_RATES)
    output_tables = (Tables.FACT_SALES_LINE, Tables.FACT_SALES_TXN)
```

The class attributes are literals on purpose: lineage tooling, the audit log (`job_run_log.input_tables`,
`output_tables`) and the documentation read them without running the job. Jobs that touch files or
external systems declare `input_sources` / `output_paths` strings such as
`"hdfs:/data/synthmart/landing/pos_transactions"`, `"jdbc:erp/dbo.supplier_master"` or
`"jdbc:reporting/crm.customer_scores"`.

`write_table()` aligns the frame to the target schema by name (case-insensitive), NULL-fills missing
columns, drops extras, raises `SchemaMismatchError` when a partition column is missing, then does a
positional `insertInto` with dynamic partition overwrite. The column order in `sql/ddl` is therefore
part of the contract with the writers.

### 2.2 Runners

| Runner | Console script | Called from |
|---|---|---|
| `run_ingestion.py` | `sa-run-ingestion` | `run_ingestion.sh` (shell actions of `wf_ingest_daily`, `wf_clickstream_hourly`), spark action `jdbc_extracts` |
| `run_staging.py` | `sa-run-staging` | `wf_stage_core_daily`, `wf_clickstream_hourly` |
| `run_core_build.py` | `sa-run-core-build` | `wf_stage_core_daily`, `run_stage_core.sh`, replays |
| `run_features.py` | `sa-run-features` | `wf_features_scoring_daily`, `wf_heavy_backfill_weekly` (`rolling_features`) |
| `run_scoring.py` | `sa-run-scoring` | `wf_features_scoring_daily` |
| `run_marts.py` | `sa-run-marts` | `wf_marts_reporting_daily`, `run_marts.sh` |
| `run_dq.py` | `sa-run-dq` | `run_dq_checks.sh` (end of `wf_daily_master`) |
| `run_reports.py` | `sa-run-reports` | `run_reports.sh` |
| `run_heavy_backfill.py` | `sa-run-heavy-backfill` | `wf_heavy_backfill_weekly`, `run_heavy_backfill.sh` |
| `run_maintenance.py` | `sa-run-maintenance` | `run_maintenance.sh` (`wf_maintenance_monthly`) |

All runners share `GroupRunner` / `StepRunner` from `step_registry.py`: standard flags (`--env`,
`--config-dir`, `--run-date`, `--step`, `--param k=v`, `--dry-run`, `--spark-profile`), one
SparkSession sized for the largest selected step (`config/spark/job_profiles.yaml`: `small`,
`medium`, `large`, `heavy`, `reporting`), steps executed in registry order, and exit codes 0 / 1 / 2.

## 3. HDFS layout

All paths are built by `HdfsPaths` (`src/store_analytics/common/path_registry.py`); roots come from
the `hdfs` section of `config/base.yaml`. Directory dates are compact (`20240115`), partition values
ISO (`2024-01-15`).

```
hdfs://nameservice1
├── data/synthmart/
│   ├── landing/<feed>/<yyyymmdd>/                    files pushed by SFTP (14 days)
│   │   └── _tmp/                                     partial uploads of the SFTP gateway
│   ├── control/<feed>/<yyyymmdd>/<FEED_CODE>_<yyyymmdd>.ctl, _SUCCESS, _INGEST_STATS.json
│   ├── control/clickstream/<yyyymmdd>/<HH>/_SUCCESS  hourly markers
│   ├── control/watermarks/<job_name>.json            incremental load watermarks
│   ├── raw/<feed>/ingest_dt=YYYY-MM-DD/              synth_raw locations (400 days)
│   │   ├── clickstream/ingest_dt=.../ingest_hour=HH/
│   │   └── inventory_snapshot/snapshot_dt=.../
│   ├── archive/<feed>/<yyyymmdd>/                    originals after a successful load (90 days)
│   ├── reject/<feed>/<yyyymmdd>/                     rejected records (90 days)
│   ├── warehouse/core/<table>/                       synth_core external parquet (2555 days)
│   ├── warehouse/features/<table>/                   synth_features external parquet
│   ├── audit/<table>/                                synth_audit external parquet (730 days)
│   ├── models/<model>/<version>/                     model.pkl | coefficients.json | centroids.json + manifest
│   ├── exports/<name>/<yyyymmdd>/                    reports and analysis exports
│   ├── checkpoints/<job_name>/                       heavy backfill state (_backfill_state/), Spark checkpoints
│   └── tmp/<job_name>/<run_id>/                      job scratch (3 days)
├── user/hive/warehouse/<database>.db/<table>/        managed tables: synth_stage, synth_mart, sla_breach_log
└── apps/synthmart/                                   deployed application (see section 5)
```

Retention per layer (`retention:` in `config/base.yaml`): landing 14, archive 90, raw 400, stage 120,
core/features/marts 2555, audit 730, tmp 3 days. Daily customer snapshots and inventory health keep
400 days (`snapshot_cutoff_dt` in `sql/maintenance/drop_expired_partitions.hql`). `stg_price_history`,
`stg_fx_rates` and the dimensions are never purged.

## 4. Cluster resources

| Resource | Value |
|---|---|
| Cluster | `cdh-prod`, 60 workers x 16 vcores / 128 GB (NodeManager 112 GB), HDFS HA `nameservice1` |
| YARN queues | `root.synthmart.etl` (default), `root.synthmart.heavy` (capped at 70 %, weekend window), `root.synthmart.reporting` (BI, Impala request pool) |
| Spark | `yarn`, client deploy mode, `spark2-submit`, Kryo, snappy parquet, `writeLegacyFormat=true` (Hive 2.1 / Impala 3.2 decimals), `maxAppAttempts=1` (Oozie retries actions) |
| HiveServer2 | `hs2-lb.cdh.synthmart.example:10000`, Kerberos + SSL |
| Metastore | `hms01` / `hms02.cdh.synthmart.example:9083` |
| Impala | `impalad-lb.cdh.synthmart.example:21000`, Kerberos + SSL |
| Oozie | `oozie.cdh.synthmart.example:11443` |
| YARN RM | `yarn-rm.cdh.synthmart.example:8090` (REST, CA bundle verified) |
| Service account | `svc_synthmart@SYNTHMART.EXAMPLE`, keytab `/etc/security/keytabs/svc_synthmart.keytab` |

dev and qa use the same layout on smaller clusters (`config/environments/dev.yaml`, `qa.yaml`).

## 5. Deployment to /apps/synthmart

```
developer laptop / Jenkins                         HDFS /apps/synthmart
--------------------------                         --------------------
make package     -> dist/store_analytics.zip  ---> python/store_analytics.zip      (--py-files)
src/store_analytics/jobs/run_*.py              ---> python/jobs/run_*.py            (Oozie <jar>, spark2-submit)
sql/**                                         ---> sql/**                          (hive2 <script>, SqlRunner)
scripts/*.sh, scripts/*.py                     ---> scripts/                        (Oozie <file>, ADD FILE)
config/  (zipped)                              ---> config/sa_config.zip            (Oozie <archive>#sa_config)
hdfs_download/schemas/*.avsc                   ---> schemas/loyalty_event.avsc      (loyalty_events_raw DDL)
dags/workflows/wf_*.xml                        ---> oozie/wf_*/workflow.xml         (deploy_oozie.sh)
dags/coordinators/coord_*.xml                  ---> oozie/coord_*/coordinator.xml   (deploy_oozie.sh)
(platform team)                                     lib/synth-hive-udfs-1.8.2.jar, lib/*.jar
(platform team)                                     secrets/synthmart.jceks         (credential provider)
previous release                               ---> releases/<timestamp>/           (rollback copy)
```

* `scripts/deploy_artifacts.sh --env dev|qa|prod --zip dist/store_analytics.zip` assembles the
  release, keeps the current one under `/apps/synthmart/releases/<timestamp>`, uploads, writes
  `RELEASE.json` and finally sets permissions on `/apps/synthmart`. Prod deployments refuse to run
  outside the Jenkins release pipeline (`CI=true`).
* `scripts/deploy_oozie.sh --env <env> [--submit daily|hourly|heavy|maintenance] [--kill-running]`
  validates every XML file with `oozie validate` first (one bad file aborts the deployment), uploads
  workflows and coordinators and optionally submits a coordinator with
  `config/oozie/job-<kind>.properties`.
* The edge node keeps a checkout in `/opt/synthmart/store_analytics` for the operator scripts; the
  Oozie shell actions get the scripts flat in their container working directory.
* `make package` stamps `_build_info.json` (version, git sha, build time) into the zip; every job
  copies it into the metrics map of its audit record (`version.full_version()`).

Rollback: `hdfs dfs -cp -f /apps/synthmart/releases/<ts>/* /apps/synthmart/` and, if the Oozie XML
changed, `deploy_oozie.sh --kill-running --submit <kind>` from the previous tag.

## 6. Cross-cutting concerns

**Security.** Kerberos everywhere (`scripts/kinit_service_account.sh`, keytab only). JDBC passwords,
the PagerDuty routing key, the Tableau token and the dashboard API token are resolved through
aliases from `jceks://hdfs/apps/synthmart/secrets/synthmart.jceks` (`common/secrets.py`). Customer
contact data is masked in staging (salted SHA-256 of e-mail and phone); `synthmart.pii` table
properties tag the tables for the catalog crawler. Sentry grants are managed by the platform team.

**Audit and lineage.** `common/audit.py` appends a RUNNING and a final record per run to
`synth_audit.job_run_log` (job, run date, status, timings, declared input/output tables, row counts,
metrics, Oozie workflow id). When the metastore is unavailable the record is spooled locally
(`audit.spool_dir`) and loaded later.

**Data quality.** `common/dq_framework.py` (engine) + `config/dq_rules.yaml` (86 rules: NOT_NULL,
UNIQUE, RANGE, ACCEPTED_VALUES, ROW_COUNT_MIN, FRESHNESS, REFERENTIAL, REGEX, CUSTOM_SQL,
LEGACY_EXPRESSION). CRITICAL failures are blocking; results land in `synth_audit.dq_check_results`.

**Alerting and metrics.** `monitoring/alerting.py` (`AlertManager`): e-mail through
`smtp-relay.synthmart.example`, PagerDuty for CRITICAL, chat webhook, throttled to one alert per 30
minutes per subject. Job metrics go to Graphite (`synthmart.store_analytics.*`).

**Impala metadata.** Spark and Hive writes are invisible to Impala until `REFRESH` / `INVALIDATE
METADATA`. `scripts/impala_refresh.sh` runs the list in `config/impala/refresh_tables.txt` at the end
of `wf_stage_core_daily` and `wf_marts_reporting_daily`; jobs with `impala.refresh_after_write` also
refresh their own outputs (`common/impala_utils.py`).

## 7. Environments

| Env | Config | Cluster | Notes |
|---|---|---|---|
| dev | `config/environments/dev.yaml` | `*-dev.cdh.synthmart.example` | small profiles, sample volumes, Oozie coordinators submitted by hand |
| qa | `config/environments/qa.yaml` | `*-qa.cdh.synthmart.example` | release candidates from Jenkins, prod-like data subset |
| prod | `config/environments/prod.yaml` | `cdh-prod` | CAB ticket for changes, blacklisting on, `shuffle_partitions: 2000` |
