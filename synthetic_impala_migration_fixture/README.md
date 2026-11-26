# synthmart — synthetic Cloudera data-mart fixture

`synthmart` is a **fully synthetic** repository. It is shaped like a legacy Cloudera (CDH 6-era) analytics code base that uses
PySpark 2.4, Hive, Impala, HDFS and Oozie. It exists so that code-analysis and migration-assessment tools can be run against
something realistic and safe.

> Everything here is fictional: company, business names, tables, HDFS paths, hosts, people and data values.
> No real customer data exists anywhere in the repository. Every credential is a `CHANGE_ME…` placeholder, and every host uses
> the reserved `.invalid` / `example.*` domains. Nothing in the repository can connect to a network, cluster, database or
> secret store. Shell and subprocess calls only print commands unless they are explicitly enabled (`DRY_RUN=0` and similar).
>
> This fixture has not been run through or validated by any external migration tool.

## Fictional domain

`synthmart` is the reporting and modelling data mart of an invented consumer-finance business. It covers these domains:

| domain | examples |
|---|---|
| accounts | account master, daily balance snapshots, branches, collections watchlist |
| transactions | card and transfer transactions, merchants, FX rates, daily/merchant aggregates |
| products | product reference, monthly product performance |
| customers | customer profiles (type-2 dimension), customer 360 |
| customer interactions | contact-centre and app events, sentiment, tags |
| applications | credit applications and the approval funnel |
| risk features | velocity / balance / interaction / bureau features, batch model scores, drift metrics |

## Repository layout

| path | contents |
|---|---|
| `src/synthmart/` | 157 Python modules: `common/` (shared utilities), `ingestion/`, `data_engineering/`, `features/`, `scoring/`, `analytics/`, `monitoring/`, `reporting/`, and `legacy/` (Python 2 only) |
| `tests/` | `unit/<package>/test_*.py` mirroring `src/`, `integration/`, small data files in `fixtures/`, shared fixtures in `conftest.py` |
| `Jupyter_Notebooks/` | 50 notebooks: `exploratory/`, `feature_work/`, `model_development/`, `reporting/`, `old_backups/` |
| `sql/` | `ddl/` (Hive and Impala DDL), `views/`, `staging/`, `marts/`, `maintenance/` (HiveQL `.hql`, Impala `*_impala.sql`) |
| `dags/` | Oozie workflows (`wf_*.xml`), coordinators (`coord_*.xml`) and the bundle (`bundle_synthmart.xml`) |
| `scripts/` | spark-submit wrappers, beeline/Hive CLI/impala-shell helpers, kinit, HDFS and YARN operational checks |
| `config/` | `job.properties`, `coordinator.properties`, `spark-defaults.conf`, `log4j.properties`, `env/*` examples |
| `docs/` | architecture, data flow, runbook, Oozie schedules, coding standards, onboarding |
| `data_dictionary/` | one page per schema plus `columns_glossary.csv` (generated from the catalog) |
| `hdfs_download/` | tiny sample landing files in each raw format (CSV, JSON lines, pipe/tab-delimited, Avro schema) |
| root | `setup.py`, `setup.cfg`, `tox.ini`, `Makefile`, `requirements*.txt`, `CODEOWNERS` and the four metadata files below |

## Data model

The catalog has 58 objects across six schemas:

| schema | role |
|---|---|
| `SYNTH_RAW` | external landing tables over delivered files. Storage formats are TEXTFILE (delimited, JSON SerDe, OpenCSVSerde), Avro and Parquet. |
| `SYNTH_STAGE` | typed, de-duplicated staging tables, plus `rejected_records`. |
| `SYNTH_CORE` | dimensions (the SCD2 customer and account dimensions are bucketed ORC), facts, daily/monthly snapshots, a bridge table and views. |
| `SYNTH_FEATURES` | feature tables, the wide model-ready table, batch scores and a latest-features view. |
| `SYNTH_MART` | Impala-facing Parquet aggregates, `customer_360`, and Impala views. |
| `SYNTH_AUDIT` | job run log, reconciliation, data-quality results, schema drift, model monitoring, and a Hive ACID `batch_control` table. |

The single source of truth is `synthetic_table_catalog.csv`. The DDL, `src/synthmart/common/table_names.py`,
`src/synthmart/common/catalog_columns.py` and `data_dictionary/` all agree with it, and tests enforce that agreement.

## How the dependencies connect

```
/data/landing/<source>/load_date=…      (deliveries, _SUCCESS markers; samples in hdfs_download/)
   │  synth_raw.* external tables        sql/ddl/01, partitions added by ingestion/partition_registrar.py
   ▼
synth_stage.*      ingestion/ingest_*.py (Spark: RDD text parsing, JSON, Avro)
                   sql/staging/stg_*_load.hql (HiveQL INSERT OVERWRITE for products, merchants, FX)
   ▼
synth_core.*       data_engineering/build_dim_*.py, build_fact_*.py, build_snap_*.py (SCD2, joins, windows)
   ▼
synth_features.*   features/*.py  →  feature_store_writer.py (CTAS + INSERT OVERWRITE)  →  scoring/batch_scorer.py
   ▼
synth_mart.*       analytics/*.py (Spark) and sql/marts/*_impala.sql / *.hql (Impala/Hive), then REFRESH / COMPUTE STATS
   ▼
reporting/*.py, exports under /data/curated/exports, JDBC export to a placeholder reporting DB
synth_audit.*      written along the way by common/audit.py, monitoring/*.py and data_engineering/reconciliation.py
```

Orchestration works in layers:

- `dags/bundle_synthmart.xml` starts five coordinators. Four are daily: ingestion, core build, features and scoring, and marts. The fifth, monitoring, is hourly.
- Each coordinator runs one workflow. Workflow actions point at real files:
  - spark actions use modules under `src/synthmart/`
  - hive2 actions use `sql/...`
  - shell actions use `scripts/...`
- `wf_monthly_reports.xml` has no coordinator; it is started on demand with `scripts/run_oozie_job.sh`.
- Scripts in turn call `scripts/spark_submit_wrapper.sh`, `beeline`, `hive` or `impala-shell` with files from the repository.

Every job module declares `INPUTS` and `OUTPUTS` as table constants or HDFS path literals. `synthetic_lineage.csv` is built
from those declarations, from the SQL `FROM`/`JOIN`/`INSERT` clauses, and from the Oozie and script references.
Notebooks import `synthmart` modules (`sys.path.append('../../src')`) and query catalog tables.

## Testing and expected-analysis metadata

| file | contents |
|---|---|
| `fixture_manifest.csv` | Each representative source file and the constructs it contains, such as `RDD_API`, `HIVE_DDL`, `HDFS_PATH_LITERAL`, `JDBC_READ`, `OOZIE_WORKFLOW`, `IMPALA_SQL` and `PYTHON2_SYNTAX`. It also flags intentional risks, benign lookalikes, Python-2-only files and malformed files. |
| `synthetic_table_catalog.csv` | Each table or view with its schema, columns and types, storage format and SerDe, partition and bucket columns, HDFS location, domain, layer and DDL file. |
| `synthetic_lineage.csv` | Each Python job, SQL file and notebook with its input/output tables and paths, the files upstream of it, and what orchestrates it. Oozie definitions are included with the files they invoke. |
| `expected_findings.json` | Positive and negative scanner cases. Each case has a `rule_category`, `file_path` and approximate `line_hint`. Categories describe constructs, not migration answers. |

### Intentionally risky patterns (positives, few by design)

These are labelled in the metadata, not in the code:

- **Hard-coded fake credentials:** `ingestion/jdbc_extract_ops_db.py`, `legacy/legacy_report_mailer.py`,
  `scripts/legacy_beeline_export.sh` and one notebook in `old_backups/`.
- **Nondeterministic logic:** `data_engineering/surrogate_keys.py`, `features/feature_sampling.py` and
  `scoring/champion_challenger.py`.
- **Broad driver collects and `toPandas`:** `scoring/explainability.py`, `features/feature_export.py`,
  `reporting/dashboard_extract.py` and one exploratory notebook.
- **Brittle dynamic SQL:** `analytics/ad_hoc_queries.py` and `scripts/run_adhoc_impala.sh`.

### Benign lookalikes (negatives)

These check scanners for false positives:

- comments or markdown that mention HDFS or Oozie but contain no code that uses them
- strings that contain `spark-submit` but never run it
- plain-Python `collect()` and `persist()` methods
- `functools.reduce`/`map` over lists
- `from __future__ import print_function`
- an in-memory `sqlite3` check in a test

### Python-2-only and malformed files (intentional)

- `src/synthmart/legacy/`: `legacy_txn_loader.py`, `legacy_customer_merge.py`, `legacy_report_mailer.py`,
  `legacy_utils.py`, `legacy_hive_export.py`. They are excluded from packaging, flake8 and coverage.
- `Jupyter_Notebooks/old_backups/`: `churn_model_v0_backup_2018.ipynb`, `txn_loader_test_backup_2018.ipynb` and
  `customer_merge_scratch-Copy1.ipynb`, which use the `python2` kernel.
- `Jupyter_Notebooks/old_backups/churn_eda_autosave_corrupt.ipynb` is truncated JSON on purpose.

## Running the tests (offline)

```bash
pip install -r requirements-dev.txt pyspark   # any local pyspark works for the tests
PYTHONPATH=src python -m pytest tests
```

Spark tests use a local SparkSession with no Hive metastore. They are skipped automatically when no JVM is available.
Tests for Spark-2.4-only APIs, such as `OneHotEncoderEstimator`, skip on newer PySpark versions.

## Known quirks (deliberate)

- `features/feature_store_writer.py` creates a dated scratch table, `synth_features.tmp_feat_store_wide_<yyyymmdd>`, that is not
  in the catalog, and drops it at the end of the run.
- Two writers exist for `synth_mart.customer_360`: the Spark builder and the Hive CTAS fallback
  `sql/marts/mart_customer_360_ctas.hql`. There are also two writers for `synth_features.model_scores`: `batch_scorer` and the
  lightweight `broadcast_scorer`.
- `hdfs_download/merchants.tsv` has a header row, but `synth_raw.merchants_raw` does not skip headers.
