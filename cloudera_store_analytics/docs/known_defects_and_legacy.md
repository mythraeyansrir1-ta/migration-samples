# Known defects and legacy code

Owner: Retail Data Engineering · Status at release 3.14.2 · Related: [README](../README.md#known-defects-and-legacy-code),
[operations_runbook.md](operations_runbook.md).

The repository has grown since 2019 through a CDH 5 -> CDH 6 upgrade, a Python 2.7 -> 3.6 move and
three major releases. Some old code is kept on purpose (Finance reconciliations of signed-off periods,
DR procedures, audit questions) and some defects are known and accepted for now. This page is the
single list. **Do not fix these as a side effect of unrelated work**: open or reference the ticket,
agree with the owner, and update this page in the same PR.

## 1. Defect register

| # | Location | Defect | Impact | Status |
|---|---|---|---|---|
| D1 | `src/store_analytics/legacy/broken_inventory_job.py` | Does not compile: unbalanced parentheses in `execute()` (the `inventory_value_cost` and `load_ts` expressions are never closed; Python reports a `SyntaxError` around line 74). Half-converted 2.x `InventoryPositionJob` (`build_inventory_position_v2`), parked when the logic moved to `FactInventoryBuildJob` (RDE-1388). | None at runtime - never imported, not in the step registry, not scheduled. Breaks any tool that byte-compiles the whole tree. | Excluded from `make compile-check` (`PY2_ONLY`), flake8, pylint, isort and coverage. Delete once supply chain confirms nothing references the v2 output (open). |
| D2 | `src/store_analytics/legacy/old_sales_aggregator.py` | **Python 2 only** (print statements, `getopt`, RDD code for Spark 1.6). Writes `synth_mart.daily_store_sales_v1`, a table dropped from the metastore after release 2.0 (RDE-518). | Cannot run on the Python 3.6 parcel; `--reconcile` output for FY2019/FY2020 can only be reproduced on the retired CDH 5 interpreter. | Kept for the Finance v1/v2 reconciliation (returns netting, fixed CAD rate). Frozen. |
| D3 | `src/store_analytics/legacy/legacy_report_mailer.py` | **Python 2 only** (`StringIO`, `email.MIMEMultipart`, `0L` literals). Reads `synth_mart.daily_store_sales_v1` (falls back to `daily_store_sales`). Contains an inline SMTP credential placeholder from the CDH 5 days. | Not runnable on Python 3; replaced by `reporting/daily_sales_report.py` + `monitoring/alerting.py` in release 2.3 (RDE-702); cron entry removed. | Kept for the FY2020 audit trail. Credential clean-up tracked in RDE-1971 together with D4. |
| D4 | `src/store_analytics/ingestion/legacy_ftp_pull.py` | **Python 2 only** (`urllib2`, print statements, `except IOError, e`). Cron script on the old edge node `edge01` pulling vendor price/cost files from FTP; inline FTP credential placeholder. | Not importable from the package; runs only under the system Python 2.7 of `edge01`. Two suppliers (SUP10017, SUP10021) still depend on it. | Retire when both suppliers move to SFTP (blocked on the vendors since 2022, RDE-204). Credential clean-up RDE-1971. |
| D5 | `src/store_analytics/legacy/hive_context_etl.py` | Imports `store_analytics.common.legacy_helpers` (`build_partition_list`, `hive_session_settings`, `record_load_stats`), a module removed in 2.x. | The fact_returns DR script fails at start-up with `ImportError`. Step 4 of the "Returns rebuild" runbook procedure is therefore unavailable. | Open. Either restore the three helpers or remove the step from the runbook (RDE-2140 follow-up discussion). |
| D6 | `dags/workflows/wf_maintenance_monthly.xml` | The last action `purge_old_snapshots` runs `purge_old_snapshots.sh`, which was removed from `scripts/` in the RDE-2140 follow-up. | The monthly maintenance workflow ends KILLED every month after all real work is done; an alert e-mail goes out. | Known; on-call closes the alert. Remove the action or restore the script (snapshot purging is now done by `run_maintenance.py --action purge_partitions`). Listed in `KNOWN_MISSING` of `tests/ops/test_ops_oozie_workflows.py`. |
| D7 | `sql/maintenance/drop_expired_partitions.hql` | Still contains `ALTER TABLE synth_stage.stg_clickstream_events_old DROP ...`. The pre-v2 clickstream stage copy was retired with the v2 cutover (RDE-1874), so the table no longer exists. | `hive.exec.drop.ignorenonexistent` only covers missing partitions, not missing tables: the `drop_expired_partitions` action fails at that statement, and the statements after it (rest of stage, core, features, marts) do not run that month. | Open. Remove the statement; until then on-call runs the remaining statements by hand when the action fails. |
| D8 | `Jupyter_Notebooks/backups/` | Stale backup notebooks: `rfm_segmentation_analysis-Copy1.ipynb` imports `store_analytics.features.old_rfm.build_rfm_table` (module removed); `churn_model_training_v1_backup_2019.ipynb` targets the retired "PySpark (Python 2.7)" kernel (`cPickle`, print statements, `sklearn.cross_validation`). | Notebooks fail on the first code cell on the current PySpark2 kernel. | Kept as history of the first RFM segments (RDE-604) and the `churn_gbt` 1.0.0 training. Do not run; use the notebooks under `analytics/` and `modeling/`. |

Decommissioned names that still appear in legacy code: `synth_mart.daily_store_sales_v1` (D2, D3) and
`synth_stage.stg_clickstream_events_old` (D7). Neither is registered in `table_registry.py`.

## 2. Python-2-only and non-compiling files

| File | Why it is not Python 3 | Excluded from |
|---|---|---|
| `src/store_analytics/legacy/old_sales_aggregator.py` | print statements, Spark 1.6 HiveContext idioms | `PY2_ONLY` in Makefile (compile-check, package byte-compile), flake8 `exclude`, isort `skip_glob`, pylint `ignore = legacy`, coverage `omit` |
| `src/store_analytics/legacy/legacy_report_mailer.py` | `StringIO`, `email.MIMEMultipart` / `email.Encoders`, long literals `0L` | same |
| `src/store_analytics/ingestion/legacy_ftp_pull.py` | `urllib2`, print statements, `except IOError, e` | `PY2_ONLY`, flake8 `exclude`, pylint `ignore = legacy_ftp_pull.py`, coverage `omit` (it lives outside `legacy/`, so the isort glob does not cover it) |
| `src/store_analytics/legacy/broken_inventory_job.py` | not Python 2 either - it simply does not parse (D1) | same |

`make package` still copies these files into `store_analytics.zip` (the package is the whole
`src/store_analytics` tree); importing them on the cluster fails. Nothing in the package imports them,
and `legacy/__init__.py` deliberately imports nothing. Tests never import them.

`src/store_analytics/legacy/deprecated_udfs.py` is written to import under both interpreters
(`from __future__ import ...`), and `features/rdd_legacy_features.py` and
`legacy/rdd_customer_dedup.py` are valid Python 3.6 / Spark 2.4.

## 3. Legacy modules kept on purpose

| Module | Still used by | Notes |
|---|---|---|
| `legacy/rdd_customer_dedup.py` | `engineering/dedup_engine.py` `FuzzyCustomerDedupStrategy` (lazy import), monthly fuzzy customer pass | Jaro-Winkler over name + postal code with blocking; tested in `tests/unit/legacy/test_rdd_customer_dedup.py` |
| `legacy/v1_fact_sales_builder.py` (`V1FactSalesBuildJob`, `build_fact_sales_v1`) | Finance FY2021 restatements (manual, with a FIN ticket) | POS only; pro rata discount allocation without the remainder fix-up (cent drift); current `dim_product` row instead of as-of; FX of the business date without carry-forward; store currency from the ERP store master. **Overwrites `synth_core.fact_sales_line` partitions** - run only into a scratch environment or with the data owner's approval. Not in the step registry. |
| `legacy/hive_context_etl.py` | DR runbook "Returns rebuild" step 4 | broken, see D5. Differences to `FactReturnsBuildJob`: no 90-day lookback (original sale date from the txn id), 2020 fraud rule, FX of the return date. |
| `legacy/deprecated_udfs.py` | `old_sales_aggregator.py` | 1.x HiveContext UDFs (category remap, region override, tender groups); mapping tables from `legacy_mappings.yaml` (RDE-214). Superseded by `common/udfs.py`. |
| `features/rdd_legacy_features.py` | `CustomerLtvHistoryJob --param compat_mode=true`, quarterly LTV decile reconciliation | 2019 RDD implementations of frequency / monetary / recency; Finance signed off the 2020 LTV deciles on these numbers. |
| `scoring/legacy_mllib_scoring.py` (`LegacyMllibPropensityJob`) | one remaining campaign tool | MLlib logistic regression `propensity_legacy_lr` 1.0.7; runs only when `scoring.legacy_mllib_enabled` is true. |
| `sql/staging/stg_pos_transactions_load.hql`, `stg_pos_line_items_load.hql` | DR path ("Spark unavailable") | rules duplicated from the Spark staging jobs; retirement RDE-1720 |
| `sql/staging/stg_returns_load.hql` + `scripts/normalize_return_reason.py` | production while `useLegacyHiveStaging=true` (R04 returns kiosks, RDE-1866) | Hive `TRANSFORM` streaming; same mapping as `stage_returns.py` |
| `sql/marts/mart_customer_360.hql` | Hive backfill of old customer 360 snapshots, DR | segment / NBA rules duplicated from `Customer360BuildJob`; the 7-day contact suppression of the Spark job is missing |
| `sql/maintenance/rebuild_dim_date.hql` | DR rebuild of `dim_date` | only knows the 2019 holiday list; `DimDateBuildJob` is the primary writer |
| `scripts/hive_cli_legacy_runner.sh` | DR when HiveServer2 is down | Hive CLI bypasses HiveServer2 / Sentry; deprecated on CDH 6 (RDE-1011), edge node only |
| `Jupyter_Notebooks/backups/*` | history | see D8 |

## 4. Known functional gaps and tech debt

* **Dual implementations.** POS staging (Spark + HQL), returns staging (Spark + HQL TRANSFORM), customer
  360 (Spark + HQL), promo effectiveness (Spark incremental + HQL history with a different baseline,
  RDE-2374), basket affinity and price elasticity backfills (Spark + Hive alternatives). Rule changes
  must be made in every copy; `tests/sql/test_sql_staging_marts.py` and the parity notebook
  (`Jupyter_Notebooks/engineering/hive_vs_spark_staging_parity.ipynb`) help.
* **Layer skip.** There is no core shipments fact; `InventoryHealthJob` and `ReplenishmentAnalysisJob`
  read `synth_stage.stg_shipments` directly and therefore depend on its 120-day retention.
* **Hive bucketing from Spark.** `dim_customer`, `customer_rfm_daily` and `basket_affinity_pairs` are
  declared bucketed but written by Spark 2.4, which does not produce Hive bucket files. Sorted-merge
  bucket joins must stay off. Some environments still declare 64 buckets for `basket_affinity_pairs`
  (RDE-2051).
* **ACID table and Spark.** `sla_breach_log` can only be written and reliably read through beeline.
* **Impala views.** `v_exec_kpi_latest` and `v_store_sales_wow` are Impala dialect; Spark may refuse to
  expand them.
* **Late CDC.** CRM records older than the open SCD2 version are ignored (RDE-1488); a real
  back-dated correction needs a manual dimension repair.
* **Merchandising re-orgs.** Department year-over-year in the marts is distorted after hierarchy
  re-orgs because the marts use the current hierarchy (as-of hierarchy proposal pending).
* **Arrow.** `spark.sql.execution.arrow.enabled` is off on the cluster (timestamp shifts in `toPandas`,
  RDE-1290) and pandas UDFs need `ARROW_PRE_0_15_IPC_FORMAT=1` with pyarrow 0.15.
* **Credentials in legacy code.** The Python-2-only mailer and FTP pull still carry inline credential
  placeholders from before the credential store existed (RDE-1971). Current code resolves every
  secret through aliases (`common/secrets.py`).
* **Partner SFTP** only accepts password logins; key-based access requested in RDE-1420 (open on the
  vendor side).
* **Vendor FTP** for two suppliers (D4) depends on `edge01`, which is otherwise decommissioned.

## 5. Rules for touching legacy code

1. Read the module docstring - it names the consumer and the ticket.
2. Never schedule anything from `src/store_analytics/legacy/` and never import it from the package
   root. New code goes elsewhere.
3. Python-2-only files stay Python 2 until they are deleted; porting them would change numbers that
   Finance has signed off.
4. When a defect is fixed, remove it from this page, from the README table and from any exclusion
   list (`PY2_ONLY`, `setup.cfg`, `KNOWN_MISSING`) in the same PR.
