# minimart: a compact synthetic Cloudera fixture

`minimart` is a small, **fully synthetic** repository of 60 files. It is shaped like a legacy CDH 6-era analytics project and uses:

- PySpark 2.4
- Hive
- Impala
- HDFS
- Oozie

It exists for exercising code-analysis and migration-assessment tools on something realistic, interconnected and safe.

> All of the following are fictional: business names, tables, HDFS paths, hosts, people and data.
> No real customer data is present. Credentials are `CHANGE_ME…` placeholders, and hosts use the reserved `.invalid` domain.
> Nothing connects anywhere: shell and subprocess commands only print unless explicitly enabled (`DRY_RUN=0`, `MINI_EXEC=1`).
> This fixture has not been tested by any external migration tool.

## Fictional domain

`minimart` is the nightly data mart of an invented lender. It covers:

- **accounts:** the account master and a daily balance snapshot
- **transactions:** card and transfer events, plus merchant reference data
- **products:** product reference data and the monthly product book
- **customer interactions:** contact-centre events
- **applications:** loan applications
- **risk features:** vendor risk scores, behavioural features and a logistic PD score

## Layout

| path | contents |
|---|---|
| `src/minimart/common/` | `settings.py` (paths, properties, secrets), `spark_utils.py` (session, HiveContext, UDFs, RDD parsing), `sql_io.py` (Hive writes, Impala/beeline commands, JDBC, run audit), `tables.py` (catalog constants) |
| `src/minimart/ingestion/` | `load_transactions.py` (RDD text parsing), `load_customers_accounts.py` (MSCK, JSON/Avro staging), `jdbc_pull_reference.py` |
| `src/minimart/data_engineering/` | `build_core.py`: SCD2 dimensions, facts, daily snapshot |
| `src/minimart/features/`, `scoring/`, `analytics/` | `risk_features.py` (window features, MAP/ARRAY), `batch_score.py` (broadcast + mapPartitions, legacy pandas_udf), `marts.py` |
| `src/minimart/monitoring/`, `reporting/` | `dq_audit.py` (DQ results, ACID MERGE via beeline), `exports.py` (CSV and JDBC exports) |
| `src/legacy/` | `old_txn_job.py`: Python 2.7 / Spark 1.6 replay job |
| `tests/` | `conftest.py`, three test modules, and one pipe-delimited fixture file. 28 tests run offline on a local SparkSession. |
| `sql/` | `ddl/` (Hive and Impala DDL), `views/`, `staging/`, `marts/` (Impala), `maintenance/` (Hive) |
| `dags/` | `coord_daily.xml`, `wf_daily.xml`, `wf_monthly.xml` |
| `scripts/` | `spark_submit_job.sh`, `ops_checks.sh` (HDFS `_SUCCESS` checks, Impala refresh, Impala SQL runner, ad hoc beeline) |
| `config/` | `job.properties`, `spark-defaults.conf`, `log4j.properties`, `env.example` |
| `docs/`, `data_dictionary/`, `hdfs_download/` | architecture notes, generated column dictionary, two tiny landing samples |

## Data model

There are 40 objects across six schemas:

| schema | contents |
|---|---|
| `SYNTH_RAW` (8) | external landing tables: delimited text, JSON SerDe, OpenCSVSerde, Avro, Parquet |
| `SYNTH_STAGE` (8) | typed staging; STRUCT, ARRAY and MAP columns |
| `SYNTH_CORE` (9) | bucketed ORC SCD2 dimensions, facts, a snapshot and a view |
| `SYNTH_FEATURES` (6) | partitioned feature tables, scores and a latest-profile view |
| `SYNTH_MART` (6) | Impala-facing Parquet marts, a CTAS-built summary and an Impala view |
| `SYNTH_AUDIT` (3) | run log, DQ outcomes (ARRAY&lt;STRUCT&gt;), and the Hive ACID `batch_ctrl` |

`synthetic_table_catalog.csv` is the source of truth. `sql/ddl`, `sql/views`, `src/minimart/common/tables.py` and
`data_dictionary/tables.md` all match it, and `tests/test_common.py` checks that the DDL defines every catalog object.

## How the pieces connect

```
ops DB --JDBC--> /data/landing/{merchant_ref,product_ref}    ingestion/jdbc_pull_reference.py
/data/landing/<feed>/load_dt=...  --> synth_raw.*             (external tables; MSCK / ADD PARTITION)
synth_raw / landing files         --> synth_stage.*           ingestion/load_*.py, sql/staging/stg_reference_load.hql
synth_stage.*                     --> synth_core.*            data_engineering/build_core.py
synth_core.* + synth_stage.*      --> feature tables          features/risk_features.py
synth_features.*                  --> score_output            scoring/batch_score.py
core + features                   --> synth_mart.*            analytics/marts.py (daily), sql/marts/mart_monthly_impala.sql (month end)
synth_mart.*                      --> exports + reporting DB  reporting/exports.py
run log / DQ / batch control      --> synth_audit.*           common/sql_io.run_job, monitoring/dq_audit.py
```

Orchestration has three layers:

- `dags/coord_daily.xml` waits for the `_SUCCESS` flag on the transaction landing feed, then starts `dags/wf_daily.xml`.
- `wf_daily.xml` runs:
  - spark actions for every job under `src/minimart/`
  - a hive2 action for `sql/staging/stg_reference_load.hql`
  - shell actions for `scripts/ops_checks.sh`
- `dags/wf_monthly.xml` runs the Impala month-end SQL, then `sql/maintenance/maintenance.hql`, then `reporting/exports.py` through `scripts/spark_submit_job.sh`.

## Testing and expected-analysis metadata

| file | contents |
|---|---|
| `fixture_manifest.csv` | Each representative file with the constructs it contains, such as `RDD_API`, `HIVE_DDL`, `HDFS_PATH_LITERAL`, `JDBC_READ`, `OOZIE_WORKFLOW`, `IMPALA_SQL` and `PYTHON2_SYNTAX`. It also flags intentional risks and benign lookalikes. |
| `synthetic_table_catalog.csv` | Each table or view with its schema, columns and types, storage format and SerDe, partitions, buckets, HDFS location and DDL file. |
| `synthetic_lineage.csv` | Each job and SQL file with its input and output tables or paths, its upstream producers, and the Oozie workflow that runs it. |
| `expected_findings.json` | Positive and negative scanner cases, each with a rule category, file path and approximate line. Categories describe constructs, not migration answers. |

### Intentionally risky patterns

There are eight. They are labelled in the metadata, not in the code:

- **Hard-coded fake credentials:** `src/minimart/ingestion/jdbc_pull_reference.py` and `scripts/ops_checks.sh`.
- **Nondeterministic logic:** `src/minimart/features/risk_features.py` samples without a seed.
- **Broad driver collect:** `src/minimart/scoring/batch_score.py` collects the whole feature frame.
- **`toPandas` on a whole mart:** `src/minimart/reporting/exports.py`.
- **Brittle dynamic SQL:** `src/minimart/reporting/exports.py` and `scripts/ops_checks.sh`.
- **Python 2 syntax:** `src/legacy/old_txn_job.py`.

### Benign lookalikes

These exist to catch false positives:

- `MetricBag.collect()` in `src/minimart/monitoring/dq_audit.py`, a plain-Python method
- `spark-submit` appearing only in usage or help text, in `src/minimart/reporting/exports.py` and `scripts/ops_checks.sh`
- a stable hash-based champion/challenger split in `src/minimart/scoring/batch_score.py`

### Python 2 only / malformed

- `src/legacy/old_txn_job.py` is the only file that is Python 2 only. It is excluded from packaging and flake8.
- There are no intentionally malformed files.

## Running the tests (offline)

```bash
pip install pytest pyspark
PYTHONPATH=src python -m pytest tests
```

Spark tests use a local SparkSession with no metastore. They skip automatically when pyspark or a JVM is missing.
