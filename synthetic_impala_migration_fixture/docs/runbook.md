# Runbook

All commands below are examples against fictional hosts. Credentials are placeholders.

## Authenticate

```bash
scripts/kinit_service.sh            # wraps: kinit -kt /etc/security/keytabs/CHANGE_ME.keytab svc_synthmart@EXAMPLE.INVALID
```

## Re-run one job for a date

```bash
scripts/spark_submit_wrapper.sh src/synthmart/data_engineering/build_fact_transaction.py --run-date 2024-03-31
# dry run (no writes, no audit row):
scripts/spark_submit_wrapper.sh src/synthmart/data_engineering/build_fact_transaction.py --run-date 2024-03-31 --dry-run
```

## Landing file late

1. `scripts/check_landing_success.sh transactions 2024-03-31` - is the `_SUCCESS` marker there?
2. If late batches arrived after staging, replay them with `sql/staging/stg_transactions_late_batches.hql`.
3. Re-run `build_fact_transaction` and the downstream feature and mart jobs.

## Impala shows stale numbers

Run `scripts/impala_refresh_marts.sh` (executes `sql/maintenance/refresh_marts_impala.sql`), then
`scripts/impala_compute_stats.sh`.

## Batch control stuck in OPEN

`synth_audit.batch_control` is ACID. Inspect with beeline, then close the batch through
`ingestion/batch_control_client.py`; run `sql/maintenance/compact_batch_control_acid.hql` if delta
files pile up.

## Failed run triage

```sql
SELECT * FROM synth_audit.vw_latest_job_status WHERE status = 'FAILED';
SELECT * FROM synth_audit.data_quality_results WHERE run_date = '2024-03-31' AND overall_status <> 'PASS';
```
