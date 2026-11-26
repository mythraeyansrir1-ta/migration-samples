-- Weekly / month-end Hive maintenance.
-- Run: beeline -u "${BEELINE_URL}" --hivevar run_dt=2024-06-30 --hivevar retain_from=2024-03-31 \
--      -f sql/maintenance/maintenance.hql

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

-- Register landing partitions that arrived outside the normal flow.
MSCK REPAIR TABLE synth_raw.acct_master_raw;
MSCK REPAIR TABLE synth_raw.cust_profile_raw;
MSCK REPAIR TABLE synth_raw.contact_events_raw;
ALTER TABLE synth_raw.txn_events_raw ADD IF NOT EXISTS
    PARTITION (load_dt='${hivevar:run_dt}', batch_no='b99')
    LOCATION '/data/landing/txn_events/load_dt=${hivevar:run_dt}/batch_no=b99';

-- ACID control table: compact delta files.
ALTER TABLE synth_audit.batch_ctrl COMPACT 'major';
SHOW COMPACTIONS;

-- Small-file clean-up for bucketed ORC dimensions.
ALTER TABLE synth_core.d_account CONCATENATE;
ALTER TABLE synth_core.d_customer CONCATENATE;

-- Column statistics for the optimiser.
ANALYZE TABLE synth_core.f_txn PARTITION (txn_dt='${hivevar:run_dt}') COMPUTE STATISTICS;
ANALYZE TABLE synth_core.f_txn PARTITION (txn_dt='${hivevar:run_dt}') COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE synth_core.d_customer COMPUTE STATISTICS FOR COLUMNS cust_no, tier;

-- Retention: drop old run-log and stage partitions.
ALTER TABLE synth_audit.run_log DROP IF EXISTS PARTITION (run_dt < '${hivevar:retain_from}');
ALTER TABLE synth_stage.txn_events_stg DROP IF EXISTS PARTITION (txn_dt < '${hivevar:retain_from}') PURGE;

-- Rebuild the snapshot partition in place to merge small files (dynamic partition).
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.merge.mapredfiles=true;
INSERT OVERWRITE TABLE synth_core.s_account_daily PARTITION (snap_dt)
SELECT acct_key, cust_key, product_key, balance_amt, limit_amt, utilisation, dpd, acct_status, snap_dt
FROM synth_core.s_account_daily
WHERE snap_dt = '${hivevar:run_dt}'
DISTRIBUTE BY snap_dt;
