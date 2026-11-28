# Heavy workloads

Owner: Retail Data Engineering, heavy workloads rota (MO, KM, PN, HW) · Source of the numbers:
`config/heavy_jobs.yaml` (measured on `cdh-prod`, keep it current after tuning) · Related:
[operations_runbook.md](operations_runbook.md), [oozie_scheduling.md](oozie_scheduling.md).

Six workloads take many hours at production volume. They never run on the daily path: they are
split into restartable chunks by `src/store_analytics/jobs/run_heavy_backfill.py`, scheduled in the
weekend window of the heavy queue by `coord_heavy_backfill_weekly` / `wf_heavy_backfill_weekly`, and
can be run by hand with `scripts/run_heavy_backfill.sh`.

## Cluster assumption

| | |
|---|---|
| Cluster | 60 workers x 16 vcores / 128 GB (NodeManager 112 GB), HDFS HA `nameservice1` |
| Queue | `root.synthmart.heavy`, capped at 70 % of the cluster (672 vcores, ~4.7 TB) |
| Window | Saturday 18:00 UTC to Monday 06:00 UTC (capacity agreement RDE-1560) |
| Coordinator timeout | 2880 minutes; `execution=LAST_ONLY` - a missed weekend is not replayed, the next window resumes unfinished chunks |
| Spark profile | `heavy` (`config/spark/job_profiles.yaml`) plus per-workload `spark_conf` |
| dev / qa | volumes shrunk through `config/environments/<env>.yaml` |

## Summary

| Workload | Implementation | Chunk | Parallel chunks | Estimated input | Runtime min / typical / max |
|---|---|---|---|---|---|
| `basket_affinity_history` | `features.basket_affinity` (`BasketAffinityJob`, `mode=backfill`); Hive alternative `sql/marts/heavy_basket_affinity_history.hql` | 1 fiscal period | 1 | 20B sales lines (39 periods, ~4.3B baskets), 50B candidate pairs | **22 / 26 / 31 h** |
| `customer_ltv_rebuild` | `features.customer_ltv_history` (`CustomerLtvHistoryJob`, `mode=rebuild`) | 12 months | 1 | 7.2B transactions since 2019-02; grid 40M x 60 = 2.4B rows | **20 / 23 / 26 h** |
| `web_sessionization_backfill` | `core.web_sessions` (`WebSessionizationJob`, `mode=backfill`) | 7 days | 2 | 87B click events (2 years, ~120M per day) | **20 / 24 / 28 h** |
| `promo_effectiveness_history` | `sql/marts/mart_promo_effectiveness.hql`, engine hive, `history_mode=true` | 3 months (promo end month) | 1 | 25B (5 years of promos x sales lines x bridge days) | **18 / 20 / 22 h** |
| `price_elasticity_backfill` | `features.price_elasticity` (`PriceElasticityJob`, `mode=backfill`); Hive alternative `sql/marts/heavy_price_elasticity_backfill.hql` | 13 weeks | 1 | 87B bridge rows + ~20B sales lines | 14 / 17 / 20 h |
| `price_promo_bridge_backfill` | `core.price_promo_bridge` (`PricePromoBridgeJob`, `mode=backfill`) | 1 month | 2 | 87B grid rows (~48M SKU x store per day x 5 years) | 8 / 9 / 10 h |

The promo/pricing chain is sequential: bridge (8-10 h) -> elasticity (14-20 h) -> promo effectiveness
history (18-22 h). End to end that is 40-52 hours for a full five-year rebuild, which does not fit one
weekend; the runner's resume state carries it over.

## How the runner works

```
run_heavy_backfill.py --env prod --job <name> --start-date YYYY-MM-DD --end-date YYYY-MM-DD
                      [--resume] [--engine spark|hive] [--max-parallel N] [--state-dir DIR]
                      [--param k=v ...] [--dry-run] [--list]
```

1. **Chunking.** The range is cut into chunks aligned to `chunk_unit` (`day`, `week`, `month`,
   `fiscal_period`) with `chunk_size` units each (`common/date_utils.py` `chunk_by_unit`).
2. **State.** Progress is a JSON file under `<checkpoint_dir>/_backfill_state/` on HDFS (`--state-dir`
   keeps it on local disk for edge-node runs), written at every chunk transition. A killed run
   (coordinator timeout, queue pre-emption, YARN restart) continues with `--resume` at the first
   unfinished chunk. Re-running a range that already has finished chunks needs `--resume` or
   `--param restart=true` (the old state is kept as `.prev`).
3. **Spark workloads** (`step: <group>.<step>`) run the registered job once per chunk with
   `start_date` / `end_date`, the `mode_param` and the workload `params`; a `--param` on the command
   line wins. The session uses `spark_profile` + `spark_conf` on `yarn_queue`.
4. **Hive workloads** (`sql` + `engine: hive`, or the `hive_alternative` with `--engine hive`) run the
   SQL file through beeline per chunk with `start_dt` / `end_dt` and the workload `hivevars`.
5. **Parallelism.** Up to `max_parallel_chunks` chunks at a time; `--max-parallel` can lower it,
   never raise it above 4.
6. **Monitoring.** After each chunk the runner logs an ETA from the measured chunk durations next to
   the documented estimate. With `--param max_hours=H` it warns at start when the documented worst
   case exceeds the window (the weekly workflow passes `heavyMaxHours=46`).
7. **Exit codes.** 0 every chunk succeeded, 1 a chunk failed (state kept for `--resume`), 2 bad
   configuration or arguments. With `--param fail_fast=false` the remaining chunks still run and the
   job ends PARTIAL with the failed chunks listed.

`scripts/run_heavy_backfill.sh` adds `--plan` (print the chunk plan and estimate, run nothing),
`--background` (nohup for weekend runs from the edge node) and a per-workload `flock`
(`/var/tmp/synthmart/locks/heavy_<job>.lock`), so only one backfill of a workload can run at a time.

## Weekly workflow

`wf_heavy_backfill_weekly` (properties `config/oozie/job-heavy-weekly.properties`):

```
calendar_flags
 -> price_promo_bridge_backfill   --job price_promo_bridge_backfill --start-date <runDate - 56 d> --resume --param max_hours=46
 -> price_elasticity_backfill     --job price_elasticity_backfill  --start-date <runDate - 91 d> --resume
 -> rolling_features              run_features.py --step price_elasticity,basket_affinity --spark-profile heavy
 -> [basketHistoryEnabled]        hive2: sql/marts/heavy_basket_affinity_history.hql
 -> [promoHistoryEnabled]         hive2: sql/marts/mart_promo_effectiveness.hql (history mode)
 -> [sessionBackfillEnabled]      --job web_sessionization_backfill --start-date/--end-date from properties --resume
 -> [ltvRebuildEnabled and first week of month]
                                  --job customer_ltv_rebuild --start-date 2019-02-01 --resume --param max_hours=46
```

Production defaults: `basketHistoryEnabled=false`, `promoHistoryEnabled=false`,
`sessionBackfillEnabled=false`, `ltvRebuildEnabled=true`, `bridgeWindowDays=56`,
`elasticityWindowDays=91`. The one-off history rebuilds are switched on for a weekend by changing the
properties and re-submitting the coordinator (`scripts/deploy_oozie.sh --env prod --submit heavy
--kill-running`).

## Workload notes

### basket_affinity_history

* Spark conf: `spark.sql.shuffle.partitions=7000`, dynamic allocation off, `spark.executor.instances=134`,
  `spark.executor.memoryOverhead=4g`.
* Params: `periods_per_pass=1`, `min_pair_txn_count=25`, `min_lift=1.0`, `max_consequents=200`,
  `hot_sku_threshold=0.005`, `salt_buckets=32`, `max_backfill_periods=39`,
  `max_candidate_pairs_per_period=12000000000`, `pairs_per_cluster_hour=2000000000`.
* Pair generation is ~60 % of the runtime; its shuffle peaks at ~9 TB per period. Keep 25 TB free in
  the NodeManager local directories.
* Holiday periods (P10-P12) have bigger, hotter baskets and take ~1.5x the average period.
* Run with `--param plan_only=true` (dry run) on Friday to check the estimate against the coordinator
  timeout. Hot SKUs are salted (RDE-2471); tuning history in
  `Jupyter_Notebooks/ops/heavy_job_tuning_basket_affinity.ipynb`.
* Hive alternative (DR): `heavy_basket_affinity_history.hql`, chunks of 3 fiscal periods,
  1.9-2.6 h per chunk, ~26 h for three years; needs `synth-hive-udfs` (`basket_pairs` UDTF).

### customer_ltv_rebuild

* Spark conf: `spark.sql.shuffle.partitions=6000`, `spark.sql.windowExec.buffer.spill.threshold=1048576`.
* Params: `rebuild_months=60`, `history_start=2019-02-01`, `write_batch_months=6`,
  `churn_window_days=90`, `ltv_horizon_months=36`, `annual_discount_rate=0.10`.
* Every chunk reads the full transaction history since `history_start` (cumulative values need it);
  12-month chunks trade ~15 % extra reading for restartability.
* The window stage sorts the customer x month grid by customer; customers with 60 months of history
  dominate the spill.
* Restating changes `ltv_decile` history - tell Customer Data Science before a manual run.
* Scheduled monthly, weekend after the fiscal period end (first week of the month).

### web_sessionization_backfill

* Spark conf: `spark.sql.shuffle.partitions=4000`.
* Sessions crossing midnight are carried into the next day, so each chunk reads one extra day before
  its start.
* Bot filtering runs first and removes ~18 % of the events.
* Run after a change of the session timeout (`business.session_timeout_minutes`) or the traffic
  source rules.

### promo_effectiveness_history

* Hive only (no Spark step), needs `hive.udf_jar` (`synth-hive-udfs-1.8.2.jar`); chunks by promo end
  month.
* The Spark job `analytics/promo_effectiveness.py` covers only the incremental daily path. The two
  baselines differ (RDE-2374).
* Depends on `price_promo_bridge_backfill` and `price_elasticity_backfill` for the same range.

### price_elasticity_backfill

* Spark conf: `spark.sql.shuffle.partitions=5000`.
* Params: `chunk_weeks=13`, `lookback_weeks=52`, `min_weeks_observed=12`, `min_distinct_prices=3`,
  `cross_candidates=10`, `max_backfill_weeks=270`, `drift_report=true`.
* Each chunk reads 52 weeks of bridge and sales before its first as-of week, so 13-week chunks read
  every observation ~5 times over a five-year backfill; larger chunks fan out more rows and spill.
* Pricing reviews the drift report against the published rows before the backfill is announced.
* Hive alternative (DR): `heavy_price_elasticity_backfill.hql`, 70-95 minutes per 13-week chunk.

### price_promo_bridge_backfill

* Spark conf: `spark.sql.shuffle.partitions=6000`, `spark.sql.autoBroadcastJoinThreshold=268435456`
  (dim_store expansion of chain-wide prices). Param `expand_chain_wide=true`.
* Rebuild after price history corrections (merchandising re-sends PRICE_CHANGES) or a change of the
  promo overlay rules. Two month chunks in parallel saturate the queue; a third only adds spill.
* Run `price_elasticity_backfill` and `promo_effectiveness_history` for the same range afterwards.
* Also the only heavy step in the core step registry (`HEAVY_STEPS`): excluded from
  `run_core_build.py --step all` unless `--include-heavy`.

## SLA and alerting

`config/sla.yaml` tracks the long runs with INFO severity (chat only): `market_basket` (weekly,
max 1860 minutes) and `customer_ltv` (monthly, max 1680 minutes), plus per-job limits
`feat_basket_affinity` 1860, `feat_customer_ltv_history` 1560, `feat_price_elasticity` 1200,
`build_web_sessions` 180 and `build_price_promo_bridge` 150 minutes (daily-size runs).

## Before starting a manual backfill

1. Check the heavy queue is free (`yarn application -list -appStates RUNNING,ACCEPTED | grep synthmart.heavy`) and that no
   weekend run of the same workload holds the lock.
2. `scripts/run_heavy_backfill.sh --job <name> --start <d> --end <d> --plan` and compare the estimate
   with the time left before Monday 06:00 UTC.
3. For workloads with `depends_on`, make sure the upstream workload covers the same range.
4. Announce restatements to the owners of the affected marts (Pricing, Customer Data Science, CRM).
5. Run with `--background`, follow the log, resume with `--resume` after any interruption.
6. Afterwards: `scripts/impala_refresh.sh --tables <tables>` and a DQ run for the affected pipeline
   (`scripts/run_dq_checks.sh <date> --steps dq_checks --pipeline <pipeline>`).
