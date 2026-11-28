# Oozie scheduling

Owner: Retail Data Engineering · Related: [operations_runbook.md](operations_runbook.md),
[pipelines.md](pipelines.md), [heavy_workloads.md](heavy_workloads.md).

Production scheduling is Oozie on `cdh-prod` (`https://oozie.cdh.synthmart.example:11443/oozie`).
Definitions live in the repository and are deployed by `scripts/deploy_oozie.sh`:

| Repository | Deployed to (HDFS) |
|---|---|
| `dags/coordinators/coord_*.xml` (4) | `/apps/synthmart/oozie/coord_*/coordinator.xml` |
| `dags/workflows/wf_*.xml` (8) | `/apps/synthmart/oozie/wf_*/workflow.xml` |
| `config/oozie/job-*.properties` (4) | used at submit time (`oozie job -config ... -run`) |

All workflows run as `svc_synthmart` with the `spark2` and `hive2` sharelibs
(`oozie.action.sharelib.for.spark=spark2`, `oozie.action.sharelib.for.hive2=hive2`) and HCatalog /
Hive2 credentials for the Kerberised metastore and HiveServer2.

## Overview

```
coord_clickstream_hourly    hourly :25 ------> wf_clickstream_hourly
coord_daily_master          daily 02:00 -----> wf_daily_master
                                                ├── wf_ingest_daily            (sub-workflow)
                                                ├── wf_stage_core_daily        (sub-workflow)
                                                ├── wf_features_scoring_daily  (sub-workflow)
                                                ├── wf_marts_reporting_daily   (sub-workflow)
                                                └── run_dq_checks.sh -> dq_gate
coord_heavy_backfill_weekly Saturday 18:00 --> wf_heavy_backfill_weekly
coord_maintenance_monthly   1st Sunday 08:00 > wf_maintenance_monthly
```

## Coordinators

| Coordinator | Frequency / start | Inputs (datasets) | Controls | Properties |
|---|---|---|---|---|
| `coord_daily_master` | `coord:days(1)`, `start=2024-02-04T02:00Z` | control `_SUCCESS` of `pos_transactions`, `pos_line_items`, `ecom_orders`, `customer_master`, `inventory_snapshot`, `returns` for `current(-1)` | `inputTimeout=360`, `concurrency=1`, `execution=FIFO`, `throttle=3` | `job-daily.properties` |
| `coord_clickstream_hourly` | `coord:hours(1)`, `start=2024-02-04T00:25Z` | `/data/synthmart/control/clickstream/<yyyyMMdd>/<HH>/_SUCCESS` of the previous hour | `inputTimeout=180`, `concurrency=2`, `FIFO`, `throttle=6` | `job-hourly.properties` |
| `coord_heavy_backfill_weekly` | `coord:days(7)`, `start=2024-02-10T18:00Z` (Saturday) | none (time-based) | `coordTimeoutMinutes=2880`, `concurrency=1`, `execution=LAST_ONLY` | `job-heavy-weekly.properties` |
| `coord_maintenance_monthly` | `coord:months(1)`, `start=2024-03-03T08:00Z` (first Sunday) | `job_run_log` partition of nominal date - 1 (no done flag) | timeout 720, `concurrency=1`, `LAST_ONLY` | `job-maintenance-monthly.properties` |

Details:

* **Daily master.** Business date = nominal date - 1 (`runDate`, `runDateCompact`). Only the feeds the
  morning reports cannot do without are gating; the others are validated inside their own ingest
  action. The coordinator passes `fxBackfillStartDate` (nominal - 8 days) for the FX carry-forward.
  Oozie SLA: should start within 2 h, should end within 11 h, max duration 10 h; events go to
  `slaContact`. History: RDE-1210 (datasets instead of a fixed start), RDE-1655 (timeout 360),
  RDE-2290.
* **Clickstream hourly.** Fires 25 minutes after the hour (the collector pushes at :15) for the
  previous hour (`runDate`, `runHour`). Two hours may run at once. An hour that never arrives times
  out after 180 minutes; the daily staging step picks late hours up. SLA: end within 60 minutes.
* **Heavy weekly.** The heavy queue belongs to this window from Saturday evening to Monday 06:00 UTC
  (RDE-1560). The 2880-minute timeout ends a stuck materialisation before the Monday business load;
  `LAST_ONLY` means a missed weekend is not replayed - the next window resumes the unfinished chunks.
  Rolling windows: `bridgeStartDate` = nominal - 56 days, `elasticityStartDate` = nominal - 91 days.
* **Maintenance monthly.** `coord:months(1)` keeps the day of month, so the start date is moved to the
  first Sunday once a year by the release checklist (RDE-1015). The run waits until the last daily
  master of the month has written its audit records, so purges never race the nightly load.

## Workflows

Action types: `spark` (spark2 sharelib, `${appBase}/python/jobs/<runner>.py` with `--py-files
store_analytics.zip` and the config archive `sa_config.zip#sa_config`), `hive2` (HiveQL from
`${appBase}/sql/...` with `--hivevar`s), `shell` (`${appBase}/scripts/*.sh`, often with
`capture-output`), `sub-workflow` and `email`. Spark and shell actions carry `retry-max` /
`retry-interval` from `sparkActionRetries` / `sparkActionRetryInterval`; every failure path ends in a
`notify_failure` e-mail action and the `fail` kill node.

### wf_daily_master

```
ingest (sub: wf_ingest_daily)
 -> stage_core (sub: wf_stage_core_daily)
 -> features_scoring (sub: wf_features_scoring_daily)
 -> marts_reporting (sub: wf_marts_reporting_daily)
 -> dq_checks (shell: run_dq_checks.sh ${runDate} --steps all --report-only, capture-output dq_status)
 -> dq_gate: dq_status == FAIL and dqBlocking == true -> notify_dq_failure -> fail_dq (kill)
             otherwise -> end
```

Sub-workflows use `propagate-configuration`, so `runDate`, `envName` and the switches flow down.

### wf_ingest_daily

```
fork_file_feeds
  ingest_pos_transactions -> ingest_pos_line_items ┐
  ingest_ecom_orders                               │
  ingest_customer_master                           │
  ingest_loyalty_events                            │   shell: run_ingestion.sh <feed> ${runDate}
  ingest_product_catalog                           ├─> join_file_feeds
  ingest_price_history                             │
  ingest_inventory_snapshot                        │
  ingest_shipments                                 │
  ingest_promotions                                │
  ingest_returns                                   ┘
 -> msck_repair_raw     hive2: sql/maintenance/msck_repair_raw.hql (ingest_dt)
 -> jdbc_extracts       spark: run_ingestion.py --feed store_master,fx_rates --param backfill_gaps=false
 -> fx_rates_backfill   hive2: sql/staging/stg_fx_rates_backfill.hql (start_dt, end_dt)
```

Clickstream is not part of the daily fork (hourly coordinator). `crm_customer_full` and
`register_partitions` only run by hand.

### wf_stage_core_daily

```
fork_staging
  stage_sales_digital   spark run_staging.py --step pos_transactions,pos_line_items,ecom_orders,clickstream
  stage_customer_merch  spark run_staging.py --step customer_cdc,loyalty_events,product,price_history,
                                                    inventory_snapshot,shipments,promotions
join_staging
 -> returns_path: useLegacyHiveStaging == true -> stage_returns_hive  (hive2 sql/staging/stg_returns_load.hql)
                                       else    -> stage_returns_spark (spark run_staging.py --step returns)
 -> core_dimensions  spark run_core_build.py --step dim_store,dim_product,dim_customer,dim_supplier,dim_promotion
 -> core_facts       spark run_core_build.py --step fact_sales,fact_returns,fact_inventory,fact_loyalty_ledger,web_sessions
 -> impala_refresh_core  shell impala_refresh.sh --tables <dims and facts>   (failure -> notify_refresh_failure -> end)
```

`--param late_window_days=${lateWindowDays}` is passed to the sales staging and fact steps. An Impala
refresh failure does not fail the workflow (the marts workflow refreshes again).

### wf_features_scoring_daily

```
calendar_flags        shell env_setup.sh calendar-flags ${runDate}  (is_week_end, is_period_end,
                                                                     is_month_end, fiscal_period_id, ...)
 -> features_daily     run_features.py --step customer_rfm,customer_behavior
 -> [is_week_end]      features_weekly      run_features.py --step product_demand
 -> [is_period_end]    features_period_end  run_features.py --step store_performance --param fiscal_period_id=...
 -> [is_month_end]     features_month_end   run_features.py --step customer_ltv_history
 -> [runScoring]       scoring_daily        run_scoring.py --step churn,propensity,propensity_legacy
                                                           --param freshness_wait_minutes=...
 -> [is_week_end]      scoring_weekly       run_scoring.py --step demand_forecast,champion_challenger
 -> [publishScores]    publish_scores       run_scoring.py --step publish_scores
```

### wf_marts_reporting_daily

```
calendar_flags
 -> mart_daily_store_sales   hive2 sql/marts/mart_daily_store_sales.hql (run_dt)
 -> [is_week_end]   mart_weekly_category   hive2 sql/marts/mart_weekly_category_performance.hql (week_start_dt)
 -> [is_period_end] mart_margin_summary    hive2 sql/marts/mart_margin_summary.hql (fiscal_period_id, ...)
                    -> margin_analysis     spark run_marts.py --step margin_analysis --param fiscal_period_id=...
 -> spark_marts      spark run_marts.py --step customer_360,inventory_health,promo_effectiveness,market_basket,exec_kpi
 -> [runReports]     run_reports  shell run_reports.sh ${runDate} --steps all
 -> impala_refresh_marts  shell impala_refresh.sh --run-date ${runDate}
```

### wf_clickstream_hourly

```
ingest_clickstream_hour  shell run_ingestion.sh clickstream ${runDate} --hour ${runHour}
 -> [stageAfterIngest]   stage_clickstream_hour  spark run_staging.py --step clickstream --param hour=${runHour}
```

### wf_heavy_backfill_weekly

```
calendar_flags
 -> price_promo_bridge_backfill  run_heavy_backfill.py --job price_promo_bridge_backfill --start-date ${bridgeStartDate} --resume
 -> price_elasticity_backfill    run_heavy_backfill.py --job price_elasticity_backfill --start-date ${elasticityStartDate} --resume
 -> rolling_features             run_features.py --step price_elasticity,basket_affinity --spark-profile heavy
 -> [basketHistoryEnabled]       hive2 sql/marts/heavy_basket_affinity_history.hql
 -> [promoHistoryEnabled]        hive2 sql/marts/mart_promo_effectiveness.hql (history mode)
 -> [sessionBackfillEnabled]     run_heavy_backfill.py --job web_sessionization_backfill --resume
 -> [ltvRebuildEnabled and is_first_week_of_month]
                                 run_heavy_backfill.py --job customer_ltv_rebuild --start-date 2019-02-01 --resume
```

The hive2 actions set `mapreduce.job.queuename=${queueName}` (`root.synthmart.heavy`).

### wf_maintenance_monthly

```
compaction              shell run_maintenance.sh --action compaction --tables ${compactionTables} --param engine=${compactionEngine}
 -> retention_cutoffs   shell env_setup.sh retention-cutoffs ${runDate}  (capture-output: cutoff hivevars)
 -> drop_expired_partitions  hive2 sql/maintenance/drop_expired_partitions.hql
 -> audit_retention_purge    hive2 sql/maintenance/audit_retention_purge.hql
 -> purge_partitions    shell run_maintenance.sh --action purge_partitions
 -> msck_repair         shell run_maintenance.sh --action msck_repair
 -> impala_compute_stats shell impala_refresh.sh --run-date ${runDate} --compute-stats
 -> purge_old_snapshots shell purge_old_snapshots.sh --keep ${snapshotKeepCount} --path /data/synthmart/warehouse
```

`purge_old_snapshots.sh` was removed from `scripts/` (RDE-2140 follow-up) but the action is still in
the workflow, so the last action fails and the run ends in the error path. Everything before it has
completed at that point. Tracked in [known_defects_and_legacy.md](known_defects_and_legacy.md) (D6);
`tests/ops/test_ops_oozie_workflows.py` lists it in `KNOWN_MISSING`.

## Job properties

| Property | daily | hourly | heavy weekly | maintenance |
|---|---|---|---|---|
| `queueName` | `root.synthmart.etl` | `root.synthmart.etl` | `root.synthmart.heavy` | `root.synthmart.etl` |
| `start` | 2024-02-04T02:00Z | 2024-02-04T00:25Z | 2024-02-10T18:00Z | 2024-03-03T08:00Z |
| timeout | `inputTimeout=360` | `inputTimeout=180` | `coordTimeoutMinutes=2880` | 720 (in XML) |
| `concurrency` / `execution` | 1 / FIFO | 2 / FIFO | 1 / LAST_ONLY | 1 / LAST_ONLY |
| retries | `sparkActionRetries=2`, interval 10 | 3, interval 5 | - | - |

Shared: `nameNode=hdfs://nameservice1`, `jobTracker=yarn-rm.cdh.synthmart.example:8032`,
`appBase=${nameNode}/apps/synthmart`, `oozieBase=${appBase}/oozie`, `envName=prod`,
`userName=svc_synthmart`, `pysparkPython=/opt/cloudera/parcels/Anaconda/bin/python`,
`pyFilesZip=${appBase}/python/store_analytics.zip`, `configArchive=${appBase}/config/sa_config.zip`,
`hiveJdbcUrl`, `hivePrincipal`, `hcatMetastoreUri`, `hcatPrincipal`.

Behaviour switches:

| Switch | File | Default | Effect |
|---|---|---|---|
| `useLegacyHiveStaging` | daily | `true` | returns staged by `stg_returns_load.hql` (R04 returns kiosks need the TRANSFORM path, RDE-1866) |
| `runScoring` | daily | `true` | run the scoring actions |
| `runReports` | daily | `true` | run `run_reports.sh` |
| `publishScores` | daily | `true` | publish scores to `crm.customer_scores` |
| `dqBlocking` | daily | `true` | DQ FAIL kills the master workflow |
| `stageAfterIngest` | hourly | `true` | stage each clickstream hour right after ingest |
| `basketHistoryEnabled`, `basketHistoryStart`, `basketHistoryEnd` | heavy | `false`, 2021-01-31, 2024-02-03 | 3-year basket affinity history in Hive |
| `promoHistoryEnabled` | heavy | `false` | promo effectiveness history (HQL) |
| `sessionBackfillEnabled`, `sessionBackfillStart`, `sessionBackfillEnd` | heavy | `false`, 2024-01-01, 2024-01-31 | sessionization backfill window |
| `ltvRebuildEnabled` | heavy | `true` | monthly LTV rebuild (first week of month) |
| `bridgeWindowDays`, `elasticityWindowDays` | heavy | 56, 91 | rolling windows of the weekly bridge / elasticity runs |
| `heavyMaxHours` | heavy | 46 | `--param max_hours` for the runtime warning |
| `udfJar` | heavy | `${appBase}/lib/synth-hive-udfs-1.8.2.jar` | Hive UDF jar of the heavy HQL |
| `rawRetentionDays` ... `landingRetentionDays` | maintenance | 400 / 120 / 2555 / 730 / 90 / 30 / 14 | retention cutoffs |
| `snapshotKeepCount` | maintenance | 8 | argument of the (missing) snapshot purge script |
| `compactionTables`, `compactionEngine` | maintenance | 4 tables, `spark` | monthly compaction |

## Deploying and submitting

```bash
make oozie-deploy SA_ENV=dev                                   # validate + upload, no submit
scripts/deploy_oozie.sh --env qa --only wf_stage_core_daily    # one workflow
scripts/deploy_oozie.sh --env prod --submit daily --kill-running   # schedule change (Jenkins only)
```

`deploy_oozie.sh` runs `oozie validate` on every file before uploading anything (one bad file aborts
the deployment, exit code 5), rewrites `envName` / queue for dev and qa when submitting, and with
`--kill-running` kills the running coordinator of the same name first. Workflow-only changes need no
resubmission: the next materialisation picks up the new `workflow.xml`. Coordinator changes (frequency,
datasets, controls) need `--kill-running --submit`.

## Calendar flags

`scripts/env_setup.sh calendar-flags <date>` prints `key=value` lines captured by Oozie
(`capture-output`): `is_week_end` (Saturday, fiscal week end), `is_period_end`, `is_month_end`,
`is_first_week_of_month`, `fiscal_period_id`. The same rules live in `common/date_utils.py`
(`is_week_end`, `is_fiscal_period_end`, `is_month_end`), which the runners use for their cadence checks.
