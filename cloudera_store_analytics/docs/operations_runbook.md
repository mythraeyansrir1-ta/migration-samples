# Operations runbook

Owner: Retail Data Engineering on-call (`retail-data-oncall@synthmart.example`) · Escalation: Data
Platform on-call (`dataplatform-oncall@synthmart.example`) for HDFS / YARN / Hive / Impala outages ·
Related: [oozie_scheduling.md](oozie_scheduling.md), [heavy_workloads.md](heavy_workloads.md),
[pipelines.md](pipelines.md).

All commands run on the edge node from the checkout `/opt/synthmart/store_analytics` as
`svc_synthmart`. Every script sources `scripts/env_setup.sh` and gets a Kerberos ticket through
`scripts/kinit_service_account.sh` (keytab based). `bash scripts/env_setup.sh print-env` prints the
resolved settings - paste it into the ticket when you escalate.

Oozie CLI shortcut used below:

```bash
export OOZIE_URL=https://oozie.cdh.synthmart.example:11443/oozie
```

---

## 1. Daily operations

### 1.1 Timeline (UTC, business date D = yesterday)

| Time | What | Where to look |
|---|---|---|
| 00:25 hourly | clickstream hour ingest + staging | `coord_clickstream_hourly` |
| 01:00-05:00 | feeds land, control `_SUCCESS` markers written by the push agents | `/data/synthmart/control/<feed>/<yyyymmdd>/` |
| 02:00 | `coord_daily_master` materialises, waits up to 360 min for the gating feeds | Oozie UI / `oozie jobs -jobtype coordinator` |
| 02:15-06:30 | ingest, staging, core (`daily_sales` SLA end 06:30, CRITICAL) | `synth_audit.job_run_log` |
| 03:30-08:00 | features, scoring, CRM publication (`customer_360` SLA end 08:00) | |
| 06:00-10:30 | marts, reports, exec KPI (`exec_kpi` SLA end 10:30, CRITICAL) | `/data/synthmart/exports/` |
| 06:30-09:30 | DQ, reconciliation, SLA checks, audit report | `synth_audit.v_dq_failures_recent`, audit report e-mail |
| 05:30 | landing / archive / reject housekeeping (cron) | `scripts/hdfs_landing_housekeeping.sh` log |
| 11:00-12:00 | store managers read the flash report (07:00 Eastern) | |

The coordinator SLA (`sla:info` in `coord_daily_master.xml`) alerts when the workflow has not started
by 04:00 or not finished by 13:00 UTC, or ran longer than 10 hours.

### 1.2 Morning check (on-call, by 07:30 UTC)

1. Oozie: `oozie jobs -jobtype wf -filter name=wf_daily_master_prod -len 3` - last run SUCCEEDED?
2. Audit log - anything not SUCCESS for D:
   ```sql
   SELECT job_name, status, start_ts, end_ts, error_message
   FROM synth_audit.job_run_log
   WHERE run_dt = '<today>' AND run_date = '<D>' AND status NOT IN ('SUCCESS', 'SKIPPED', 'RUNNING');
   ```
3. DQ: `SELECT * FROM synth_audit.v_dq_failures_recent WHERE check_dt = '<today>';`
   CRITICAL failures page automatically; WARN failures come by e-mail.
4. Reconciliation: rows of `synth_audit.row_count_reconciliation` for D with a non-zero difference.
5. SLA breaches: the audit report e-mail (the ACID table is read through beeline).
6. Reports: files present under `/data/synthmart/exports/daily_sales/<yyyymmdd>/` and the SFTP
   upload logged by `run_reports.sh`.

`Jupyter_Notebooks/ops/dq_failure_triage.ipynb` and `pipeline_runtime_review.ipynb` contain the
standard triage queries.

---

## 2. Reruns

All runners are idempotent per business date: partitions are overwritten (dynamic partition
overwrite), never appended, except `stg_fx_rates_backfill.hql` (`INSERT INTO` of missing days only)
and the audit tables.

### 2.1 Rerun a failed Oozie action

Fix the cause, then rerun the failed nodes only:

```bash
oozie job -rerun <workflow-id> -Doozie.wf.rerun.failnodes=true
```

For the master workflow rerun the failed **sub-workflow**; completed sub-workflows are skipped.
Do not start a second coordinator action for the same date while the first is still RUNNING
(`concurrency=1`).

### 2.2 Rerun single steps by hand

```bash
scripts/run_ingestion.sh returns 2024-01-15
scripts/run_stage_core.sh stage_returns 2024-01-15
scripts/run_stage_core.sh core:fact_returns 2024-01-15
scripts/run_features.sh --steps customer_rfm --run-date 2024-01-15 --force
scripts/run_marts.sh --steps customer_360 --run-date 2024-01-15
scripts/run_marts.sh --sql marts/mart_daily_store_sales.hql --run-date 2024-01-15
scripts/run_reports.sh 2024-01-15 --steps daily_sales --recipients someone@synthmart.example
scripts/impala_refresh.sh --run-date 2024-01-15 --tables synth_mart.daily_store_sales
```

Remember the dependants: a rebuilt fact means rebuilding the marts that read it (see the table in
[pipelines.md](pipelines.md)) and an Impala refresh.

### 2.3 Replay a window (core)

```bash
scripts/run_stage_core.sh build_fact_sales 2024-01-10 --end-date 2024-01-15
```

`run_core_build.py --start-date/--end-date` repeats the steps for every date, oldest first. Windows
longer than `core.max_replay_days` (31) are refused - use the heavy backfill runner instead.

### 2.4 replay_failed_partitions.py (after an outage)

After a metastore outage, HDFS safe mode or a YARN restart, several staging and core jobs may have
failed for one or more dates. `scripts/replay_failed_partitions.py` reads `synth_audit.job_run_log`
through beeline and replays the `stage_*` / `build_*` jobs whose **latest** record for a business date
is FAILED, oldest business date first, through `scripts/run_stage_core.sh <job_name> <date>`:

```bash
scripts/replay_failed_partitions.py --days 3 --list          # candidates only
scripts/replay_failed_partitions.py --days 3 --dry-run       # print the commands
scripts/replay_failed_partitions.py --days 3 --max-replays 20 --env prod
scripts/replay_failed_partitions.py --jobs stage_returns,build_fact_returns --days 2
```

* jobs that succeeded again later (Oozie retry, manual rerun) are skipped;
* `build_price_promo_bridge` and `build_dim_date` are never replayed automatically;
* exit codes: 0 nothing failed or all replays succeeded, 1 a replay failed, 2 usage, 3 audit log
  unreadable.

Afterwards rerun features / marts / reports for the affected dates and refresh Impala.

---

## 3. Backfills

| Range | Tool |
|---|---|
| up to 31 days of staging / core | `run_stage_core.sh <target> <start> --end-date <end>` |
| one mart / one period | `run_marts.sh --sql ...` or `--steps ...` with `--run-date` per date / period |
| multi-month feature or fact rebuild | `run_heavy_backfill.sh --job <workload> ...` ([heavy_workloads.md](heavy_workloads.md)) |
| FX gaps | `beeline_runner.sh -f staging/stg_fx_rates_backfill.hql start_dt=... end_dt=...` or `run_ingestion.sh fx_rates <date> --param backfill_gaps=true` |
| raw partitions not registered | `run_maintenance.sh --action msck_repair --tables synth_raw.<table>`, or `run_ingestion.py --feed <feeds> --register-partitions` (runs `RegisterRawPartitionsJob` after the feeds, `--param lookback_days=N`) |

Rules of thumb:

* Never run two writers of the same table for overlapping dates.
* Announce restatements of published numbers (sales marts, margin, customer scores) to the owners
  first; Finance-signed periods are only restated with a FIN ticket.
* Check the late-arrival window: facts already rewrite the last 7 days every night.

---

## 4. Disaster-recovery procedures

### 4.1 Replay a whole day from the archive

When raw partitions are lost or corrupted, the originals are in `/data/synthmart/archive/<feed>/<yyyymmdd>/`
for 90 days.

1. Copy the archived files back into the landing layout (or point the jobs at them):
   `hdfs dfs -cp /data/synthmart/archive/<feed>/<yyyymmdd>/* /data/synthmart/landing/<feed>/<yyyymmdd>/`.
2. Re-create the control files and `_SUCCESS` markers if they were lost (from the archive copy).
3. Re-ingest with `--param force=true` so existing raw partitions are replaced, either per feed with
   `run_ingestion.sh <feed> <date> --param force=true` or all at once from a pyspark session:
   ```python
   from store_analytics.ingestion.ingest_orchestrator import IngestOrchestrator
   orchestrator = IngestOrchestrator(spark, config, datetime.date(2024, 1, 15))
   summary = orchestrator.run(feeds=["pos_transactions", "pos_line_items", "returns"], parallelism=4)
   ```
   POS line items wait for the POS headers of the same day.
4. Continue with staging / core (`run_stage_core.sh daily <date>`) and the downstream chains.

### 4.2 Spark unavailable

If the Spark history server or the YARN queue is down for a long time, the three staging feeds with a
Hive implementation can be loaded without Spark:

```bash
scripts/beeline_runner.sh -f staging/stg_pos_transactions_load.hql business_dt=2024-01-15 ingest_dt=2024-01-15 \
    late_window_days=7 reject_dir=/data/synthmart/reject/pos_transactions/20240115/hive_dr
scripts/beeline_runner.sh -f staging/stg_pos_line_items_load.hql business_dt=2024-01-15 ingest_dt=2024-01-15 \
    late_window_days=7 reject_dir=/data/synthmart/reject/pos_line_items/20240115/hive_dr
scripts/beeline_runner.sh -f staging/stg_returns_load.hql business_dt=2024-01-15 ingest_dt=2024-01-15 \
    late_window_days=7 reject_dir=/data/synthmart/reject/returns/20240115/hive_dr scripts_dir=/apps/synthmart/scripts
```

When HiveServer2 itself is down, use `scripts/hive_cli_legacy_runner.sh` with the same arguments (Hive
CLI talks to the metastore directly; deprecated, edge node only, never from Oozie). The marts that are
pure HiveQL (`mart_daily_store_sales.hql`, `mart_weekly_category_performance.hql`,
`mart_margin_summary.hql`) can then run through `run_marts.sh --sql ... --engine beeline`; the core facts
still need Spark, so the morning reports are produced from the previous core state - tell Store
Operations.

The rules in the HQL files duplicate the Spark jobs; differences are tracked in RDE-1720 and
`Jupyter_Notebooks/engineering/hive_vs_spark_staging_parity.ipynb`.

### 4.3 Returns rebuild

`fact_returns` for a date range when the Spark staging of returns is broken:

1. Load `stg_returns` through Hive: `beeline_runner.sh -f staging/stg_returns_load.hql ...` (see 4.2).
2. Check the reject directory and the reason-code mapping (`scripts/normalize_return_reason.py`).
3. Rebuild with Spark if available: `run_stage_core.sh core:fact_returns <date>`.
4. Fallback without the Spark job: `src/store_analytics/legacy/hive_context_etl.py --start-date ...
   --end-date ...` (HiveContext DR script). **Currently broken**: it imports
   `store_analytics.common.legacy_helpers`, which no longer exists, and fails at start-up (see
   [known_defects_and_legacy.md](known_defects_and_legacy.md), D5). Until it is repaired, step 3 is the
   only supported path; escalate if Spark is unavailable.
5. Rerun `mart_daily_store_sales.hql` for the affected sale dates and refresh Impala.

### 4.4 Wrong data published to CRM

`publish_scores` writes `jdbc:reporting/crm.customer_scores` for a score date. Re-score and republish:

```bash
scripts/run_scoring.sh --steps churn,propensity --run-date 2024-01-15
scripts/run_scoring.sh --steps publish_scores --run-date 2024-01-15
```

`run_scoring.sh --allow-stale` scores even when the feature partitions of the day are missing (warns);
`--model-version` scores a specific version for shadow tests; `--no-publish` keeps scores in
`synth_mart` only.

---

## 5. Model promotion

Champion versions live in `config/models.yaml` (`churn_gbt` champion 4.2.0, challenger
5.0.0-rc1). `ChampionChallengerJob` (`eval_champion_challenger`, weekly) writes its evaluation JSON
to `/data/synthmart/models/churn_gbt/evaluations/` and only **recommends** a promotion when the
challenger's AUC gain is at least `min_auc_gain_for_promotion` (0.01); `auto_promote` is off.

To promote:

1. Review the evaluation and `Jupyter_Notebooks/modeling/champion_challenger_evaluation.ipynb` with
   Customer Data Science; check `dq_model_drift` results for the challenger.
2. Change `champion_version` (and `challenger_version`) in `config/models.yaml` in a PR.
3. Release through Jenkins (config is deployed as `config/sa_config.zip`).
4. Watch the first scoring run and the PSI checks of `ModelDriftMonitorJob` the next morning.
5. Roll back by reverting the config change; artifacts of older versions stay under
   `/data/synthmart/models/<model>/<version>/`.

---

## 6. Common failures

| Symptom | Likely cause | Action |
|---|---|---|
| `run_ingestion.sh` exits **10**, "landing validation failed" | drop incomplete, control file missing or count/MD5 mismatch | Oozie retries; if it persists, check `validate_landing_files.py --feed <f> --run-date <d>` output and contact the feed owner (`config/feeds.yaml` `owner`) |
| coordinator action WAITING past 08:00 | a gating feed's `_SUCCESS` missing (POS, e-com, CRM, WMS, returns) | ask the source team; after the 360-minute timeout the action times out and must be re-run with `oozie job -rerun <coord-id> -action <n>` |
| `ingest_pos_line_items` SKIPPED | header ingest of the day failed | fix and rerun `pos_transactions`, then `pos_line_items` |
| reject percentage above `max_reject_pct` | layout change upstream | look at `/data/synthmart/reject/<feed>/<yyyymmdd>/`, compare with `hdfs_download/` sample, run `dq_schema_drift` |
| `SchemaMismatchError` in `write_table` | DDL and job out of step (partition column missing) | check the last release; DDL changes are deployed before code |
| facts with many `-1` keys | dimension build failed or ran after the facts | rebuild the dimension, then the fact for the affected dates |
| `ModelLoadError` in scoring | artifact or manifest missing on HDFS for the configured version | `hdfs dfs -ls /data/synthmart/models/<model>/<version>/`, fix `models.yaml` |
| scoring FAILED "inputs stale" | feature partition of D missing | rerun the feature step, then scoring; `--allow-stale` only with CRM's agreement |
| Impala shows yesterday's numbers | refresh failed (non-fatal, `notify_refresh_failure`) | `scripts/impala_refresh.sh --run-date <d>` |
| `impala_refresh.sh` "table not found" | DDL deployed in Hive but Impala catalog stale | `scripts/impala_refresh.sh --invalidate-only` |
| `wf_maintenance_monthly` ends KILLED at `purge_old_snapshots` | known defect D6, script removed | all real work is done by then; confirm earlier actions succeeded, close the alert |
| `drop_expired_partitions` fails on `stg_clickstream_events_old` | known defect D7, table retired | run the remaining statements by hand or skip; see known defects |
| heavy backfill killed at the coordinator timeout | ran past Monday 06:00 | nothing to do; the next window resumes; check the ETA log |
| `sla_breach_log` insert fails | HiveServer2 / ACID lock timeout | rerun `run_dq_checks.sh <d> --steps sla`; compaction backlog -> platform team |
| YARN application stuck ACCEPTED | queue full (heavy backfill overlapping a weekday) | `yarn application -list -appStates RUNNING,ACCEPTED`; kill the overrun backfill if the daily SLA is at risk |
| HDFS quota exceeded on `/data/synthmart/tmp` | stale scratch directories | `scripts/hdfs_landing_housekeeping.sh --tmp-days 1` |
| Kerberos `GSS initiate failed` | ticket expired in a long session | `scripts/kinit_service_account.sh --force` |

### Late files

* Within 7 days of the business date: just rerun ingestion and staging for the original date; facts
  pick late lines up and rewrite the original partition (`is_late_arrival`). Marts rebuild the last 7
  days every night.
* Older than 7 days: rows go to the reject directory; replay by hand with the window replay (2.3) and
  rebuild the marts of those dates. Finance-closed periods need a FIN ticket.

### Small files

`dq_partition_health` flags fragmented partitions. The monthly compaction covers the usual suspects
(`compactionTables` in `config/oozie/job-maintenance-monthly.properties`); for one partition:

```bash
scripts/run_maintenance.sh --action compaction --tables synth_core.fact_sales_line --param compact_dt=2024-01-15
```

---

## 7. Contacts

| Area | Contact |
|---|---|
| POS / returns feeds | storeline-pos-team |
| Web store orders and clickstream | webstore-platform-team |
| CRM CDC | crm-integration-team |
| SynthRewards loyalty events | synthrewards-team |
| Product catalog, prices, promotions | merchandising-systems |
| WMS inventory and shipments | supply-chain-systems |
| Cluster (HDFS, YARN, Hive, Impala, Oozie) | Data Platform on-call |
| Partner SFTP | merchandising planning vendor via vendor portal |
