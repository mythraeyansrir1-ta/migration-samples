# Testing

Owner: Retail Data Engineering · Related: [README](../README.md#running-the-tests-offline),
`tests/conftest.py`, `tests/sa_testkit/__init__.py`.

The test suite runs on developer laptops and on the CI agent **without a cluster**: no Hive metastore,
HDFS, YARN, JDBC database, SMTP relay or network. External systems are replaced by fakes; Spark tests
share one local SparkSession configured to behave like the CDH Spark 2.4 runtime.

## 1. Layout

```
tests/
├── conftest.py                 shared fixtures, Spark 2.4 emulation, sys.path / PYTHONPATH setup
├── sa_testkit/                 shared test infrastructure (not collected as tests)
│   ├── spark_helpers.py        typed frames, comparisons, stub_job_io, materialize_tables
│   ├── builders.py             <table>_df(spark, rows=None) builders, frames_for(spark, job.input_tables)
│   ├── sample_rows.py          canonical, internally consistent sample rows (2024-01-14/15)
│   └── fakes.py                FakeHdfs, CommandRecorder, FakeSmtp, FakeResponse, FakeRequestsSession,
│                               RecordingSqlRunner, FakeAlertManager
├── unit/<package>/test_<module>.py   one module per source module, mirrors src/store_analytics/
├── integration/                chains of jobs over small sample frames
├── sql/                        static checks of sql/ddl, sql/staging, sql/marts, sql/views, sql/maintenance
└── ops/                        static checks of dags/, config/oozie and scripts/
```

Test module basenames are unique across the repository (`test_<module>.py`), so pytest needs no
`__init__.py` packages in the test directories.

| Suite | Modules | Test functions (approx.) | What it covers |
|---|---|---|---|
| `tests/unit/common` | 23 | 490 | job template, registries, config loader, SqlRunner, HDFS/Hive/Impala/JDBC helpers, DQ engine, business rules, fiscal calendar, UDFs |
| `tests/unit/ingestion` | 12 | 110 | landing validation, control files, each feed reader, JDBC extracts |
| `tests/unit/engineering` | 30 | 280 | staging jobs, dedup, late arrivals, watermarks, compaction, SCD2, surrogate keys, facts, sessionization, price/promo bridge |
| `tests/unit/features` | 14 | 205 | feature jobs, feature definitions and validation, seasonality, holiday calendar |
| `tests/unit/scoring` | 11 | 95 | registry, loader, assembler, churn / propensity / legacy / demand scoring, champion-challenger, publisher |
| `tests/unit/analytics` | 14 | 160 | mart builders and analysis exports |
| `tests/unit/reporting` | 10 | 80 | report jobs, formatter, distribution, dashboard export, JDBC publisher |
| `tests/unit/monitoring` | 11 | 100 | DQ runner and rules catalog, reconciliation, SLA, drift, partition health, alerting, YARN monitor |
| `tests/unit/jobs` | 6 | 80 | step registry, runners (ingestion, core build, features/scoring, heavy backfill, maintenance) |
| `tests/unit/legacy` | 1 | 19 | `rdd_customer_dedup` (the only legacy module that is tested) |
| `tests/integration` | 3 | 16 | sales core pipeline, customer features, inventory chain |
| `tests/sql` | 3 | 50 | DDL vs registries, staging / mart SQL headers and hivevars, views and maintenance SQL |
| `tests/ops` | 2 | 20 | Oozie XML structure and referenced artifacts, shell scripts (`bash -n`, conventions) |

Totals at release 3.14.2: about 140 modules and 1,700 test functions.

## 2. Running

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

make test                         # pytest tests (all suites)
make test-unit                    # SA_SKIP_SPARK_TESTS=1 pytest -m "not spark and not integration" tests/unit
make test-spark                   # pytest -m spark tests
make test-integration             # pytest tests/integration
make test-sql                     # pytest tests/sql
make test-ops                     # pytest tests/ops
make coverage                     # term + HTML report under build/htmlcov (fail_under = 60)

pytest -m "not spark"             # everything that does not need a SparkSession / Java
pytest tests/unit/engineering/core/test_fact_sales_builder.py -k discount -x
```

CI (Jenkins job `rde-store-analytics-ci`) runs `tox -e py36,lint` on a build-agent image with Java 8
and the Spark 2.4.8 tarball; `tox -e unit` and `tox -e spark` split the suites.

`requirements-dev.txt` pins the parcel versions (Python 3.6, `pyspark==2.4.8`, `pytest==4.6.11`,
`pandas==0.25.3`, `pyarrow==0.15.1`). Laptops with a newer Python cannot install those pins; install a
current `pyspark` with a Java runtime it supports, plus `pytest`, `PyYAML`, `pandas`, `pyarrow`,
`requests` and `openpyxl`. The suite is written to pass on both (see section 4).

Environment variables honoured by the suite:

| Variable | Effect |
|---|---|
| `SA_SKIP_SPARK_TESTS=1` | skip every test marked `spark` or using the `spark` fixture |
| `SA_ENV`, `SA_CONFIG_DIR`, `SA_SQL_ROOT` | defaulted by `conftest.py` to `dev`, `config/`, `sql/` |
| `JAVA_HOME` / `java` on `PATH` | required for Spark tests; without Java they are skipped |
| `SA_CONF__*` | removed by the `job_config` fixture so a developer's shell cannot leak overrides |

## 3. Markers

Declared in `tox.ini` (`[pytest]`) and registered again in `conftest.py`:

| Marker | Meaning |
|---|---|
| `spark` | needs the session-scoped local SparkSession (`spark` fixture); skipped without pyspark / Java or with `SA_SKIP_SPARK_TESTS=1` |
| `integration` | chains several modules over small sample frames |
| `slow` | takes more than ~30 seconds locally |

Most Spark modules set `pytestmark = pytest.mark.spark`; mixed modules mark individual tests.
Pure-Python logic (business rules, fiscal calendar, model evaluators, report formatting, config) is
deliberately kept outside Spark so it can be tested without Java.

## 4. How Spark 2.4 semantics are emulated

Production runs Spark 2.4 (CDH SPARK2 parcel). Developers and some CI agents run a newer local
PySpark. `tests/conftest.py` makes both behave the same for what the jobs rely on:

Builder settings (static, at session start):

| Setting | Why |
|---|---|
| `spark.sql.catalogImplementation=in-memory` | no Hive metastore; tables are created by the tests |
| `spark.sql.ansi.enabled=false` | Spark 2.4 never raised on overflow / invalid casts |
| `spark.sql.legacy.timeParserPolicy=LEGACY` | Spark 2.4 `SimpleDateFormat` parsing of feed timestamps |
| `spark.sql.storeAssignmentPolicy=LEGACY` | Spark 2.4 implicit casts on `insertInto` |
| `spark.sql.mapKeyDedupPolicy=LAST_WIN` | Spark 2.4 kept the last duplicate map key (attributes maps) |
| `spark.sql.adaptive.enabled=false` | same as the cluster (`config/base.yaml`) |
| `spark.sql.sources.partitionOverwriteMode=dynamic` | the `write_table` contract |
| `spark.sql.execution.arrow.pyspark.enabled=false` | Arrow is off on the cluster (RDE-1290) |
| `spark.sql.session.timeZone=UTC`, `-Duser.timezone=UTC`, `TZ=UTC` | deterministic timestamps |
| `spark.sql.shuffle.partitions=2`, `local[2]`, UI off | speed |

Runtime settings (applied one by one; keys unknown to, or removed from, the running PySpark are
skipped so the session never fails):

`spark.sql.legacy.statisticalAggregate=true`, `spark.sql.legacy.sizeOfNull=true`,
`spark.sql.legacy.ctePrecedencePolicy=LEGACY`, `spark.sql.legacy.setCommandRejectsSparkCoreConfs=false`,
`spark.sql.legacy.charVarcharAsString=true`, CORRECTED parquet datetime / INT96 rebase modes,
`spark.sql.legacy.allowCreatingManagedTableUsingNonemptyLocation=true`.

Environment handling:

* `ARROW_PRE_0_15_IPC_FORMAT` is removed: it is needed on the cluster (pyarrow 0.15 with Spark 2.4
  pandas UDFs) but newer PySpark refuses to create Python / pandas UDFs while it is set.
* `PYTHONPATH` is exported with `src/` and `tests/` (also as `spark.executorEnv.PYTHONPATH`) because
  Python workers are separate processes - UDF and pandas UDF tests need to import `store_analytics`.
* `PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON` point at the running interpreter.

Source code itself stays on the Spark 2.4 / Python 3.6 API level: no `DataFrame.transform`,
`F.percentile_approx`, `mapInPandas` / `applyInPandas` or type-hinted pandas UDFs (use
`F.expr("percentile_approx(...)")` and `PandasUDFType`); no dataclasses, walrus operator or
`from __future__ import annotations`. `make compile-check` byte-compiles every non-legacy module.

## 5. Fixtures

| Fixture | Scope | Provides |
|---|---|---|
| `repo_root`, `config_dir`, `sql_root`, `sample_data_dir` | session | `pathlib.Path` locations (`sample_data_dir` = `hdfs_download/`) |
| `job_config` | function | `load_config("dev")` with `audit.enabled`, `impala.refresh_after_write`, `alerting.enabled`, `metrics.enabled` off and `spark.skip_add_jar=True` |
| `spark` | session | the local SparkSession described above; skips cleanly when unavailable |
| `run_date` | function | `datetime.date(2024, 1, 15)` |
| `fake_hdfs` | function | `sa_testkit.fakes.FakeHdfs` patched into `common.hdfs_utils.run_hdfs_command` |
| `no_subprocess` | function | fails the test on any `subprocess.*` or `os.system` call; returns the attempts |

## 6. sa_testkit

### Sample data

`sample_rows.py` holds one consistent miniature of the warehouse for 2024-01-14/15: stores `S0101`-
`S0104`, `S0900` (online DC), `S0109` (Canadian, CAD) and `S0112` (non-comparable); nine customers
(one soft-deleted); products, promotions, receipts, orders, returns, inventory, loyalty events and
clickstream, plus the expected core rows computed with the pure-Python business rules
(`allocate_discount`, `tax_rate`, `loyalty_points`, `fx_rate_to_usd`, surrogate key helpers). It also
renders landing files and control files for every feed (`landing_files(feed, date)`,
`control_file_content(feed, date)`) for the ingestion tests. Unit tests do **not** read
`hdfs_download/`.

### Frames

* `spark_helpers.create_df(spark, rows, schema)` / `table_df(spark, "synth_core.dim_store", rows)` -
  typed frames from row dicts, schema taken from `common/schema_registry.py`;
* `builders.<table>_df(spark, rows=None)` - frame of a table, default sample rows when `rows` is None;
* `builders.frames_for(spark, job.input_tables, **rows_by_table)` - every input of a job at once;
* `assert_rows_equal(df, expected, order_by=..., ignore_columns=..., approx_decimal=True)`,
  `assert_schema_contains`, `assert_matches_table_schema`.

### Stubbing job I/O

```python
from sa_testkit.builders import frames_for
from sa_testkit.spark_helpers import stub_job_io

job = FactReturnsBuildJob(spark, job_config, run_date)
captured = stub_job_io(job, frames_for(spark, job.input_tables), validate_writes=True)
result = job.run()
assert result.status == "SUCCESS"
returns = captured[Tables.FACT_RETURNS]
```

`stub_job_io` replaces `read_table`, `write_table` and `refresh_impala` on the job **instance**: reads
are served from the given frames (with the partition filter applied), writes are captured (append
unions), a table the job wrote earlier in the run is readable again, and reading an unknown table
raises `KeyError` (`UnknownTableError` for unregistered names). The capture also records `.calls`,
`.reads` and `.refreshed`.

For SQL-file tests `materialize_tables(spark, frames)` registers frames as tables in the in-memory
catalog and `RecordingSqlRunner(render=True)` records rendered statements instead of executing
statements Spark cannot run (`ADD JAR`, `MSCK`, `COMPUTE STATS`, ...).

### Fakes

| Fake | Replaces |
|---|---|
| `FakeHdfs(tmp_path).install(monkeypatch)` | `hdfs dfs` commands (ls, put, get, mv, mkdir, rm, test, count, chmod) on a temp directory |
| `CommandRecorder` | `subprocess` calls of shell-outs (beeline, impala-shell, kinit), records command strings and returns canned output |
| `FakeSmtp.install(monkeypatch)` | `smtplib.SMTP`; captures messages, can simulate login / send failures |
| `FakeResponse`, `FakeRequestsSession` | `requests` (dashboard API, Tableau, YARN RM, PagerDuty, webhooks) |
| `RecordingSqlRunner` | `common.sql_runner.SqlRunner` |
| `FakeAlertManager` | `monitoring.alerting.AlertManager` |

## 7. SQL and ops suites

`tests/sql` parses the SQL files without Hive (quote-aware splitter):

* `test_sql_ddl_catalog.py` - every table in `sql/ddl` matches `TABLE_METADATA` (partitioning,
  bucketing, external/managed, location) and `schema_registry` (columns and types); `ALTER` statements
  may only append columns, re-document columns or set properties;
* `test_sql_staging_marts.py` - every staging / mart file has a header with its parameters and change
  history, every `${hivevar:...}` is documented and used, referenced tables are catalogued (or local
  `tmp_*` scratch tables that are dropped again), insert targets match the documented writers;
* `test_sql_views_maintenance.py` - view column references resolve against the DDL, maintenance
  scripts only touch catalogued objects apart from the retired ones on its allow list.

`tests/ops`:

* `test_ops_oozie_workflows.py` - the eight workflows and four coordinators exist and parse, every
  `${appBase}/scripts|sql|python/jobs` artifact they reference exists in the repository (except the
  entries of `KNOWN_MISSING`, currently `scripts/purge_old_snapshots.sh`), spark actions name
  registered steps, hive2 actions pass the hivevars their SQL needs, the coordinators only use
  properties defined in their `config/oozie/job-*.properties`;
* `test_ops_shell_scripts.py` - all 22 scripts present, `bash -n` syntax check, conventions
  (`#!/usr/bin/env bash`, `set -euo pipefail`, documented exit codes, `usage()`, sourcing
  `env_setup.sh`, no IP addresses), Python helpers compile, plus smoke checks of the calendar flags,
  `spark_submit_wrapper.sh --print-only`, `normalize_return_reason.py`, `validate_landing_files.py`
  against the `hdfs_download/` mirror and the replay candidate selection.

## 8. Writing tests

* One test module per source module, named `test_<module>.py` under the mirrored path.
* Prefer pure-Python tests for business logic; use the `spark` fixture only for DataFrame code.
* Build inputs with `sa_testkit` builders and the canonical sample rows; extend `sample_rows.py`
  rather than inventing private fixtures, so integration tests stay consistent.
* Never touch the network, HDFS, Hive or a subprocess - use `fake_hdfs`, `no_subprocess`,
  `CommandRecorder`, `FakeSmtp`, `FakeRequestsSession`.
* Never import the Python-2-only or non-compiling legacy modules
  ([known_defects_and_legacy.md](known_defects_and_legacy.md)).
* Keep tests deterministic: UTC, fixed run date 2024-01-15, seeded randomness.
