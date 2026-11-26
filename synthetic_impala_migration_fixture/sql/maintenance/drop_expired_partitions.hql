-- Retention: drop landing and staging partitions older than the cutoff.
-- External raw tables only drop metadata; the files are removed by
-- scripts/archive_landing.sh. Staging tables use external.table.purge.
-- Variables: ${hivevar:raw_cutoff}, ${hivevar:stage_cutoff}, ${hivevar:audit_cutoff}

ALTER TABLE synth_raw.accounts_raw DROP IF EXISTS PARTITION (load_date < '${hivevar:raw_cutoff}');
ALTER TABLE synth_raw.customers_raw DROP IF EXISTS PARTITION (load_date < '${hivevar:raw_cutoff}');
ALTER TABLE synth_raw.transactions_raw DROP IF EXISTS PARTITION (load_date < '${hivevar:raw_cutoff}');
ALTER TABLE synth_raw.interactions_raw DROP IF EXISTS PARTITION (event_date < '${hivevar:raw_cutoff}');

ALTER TABLE synth_stage.rejected_records DROP IF EXISTS PARTITION (load_date < '${hivevar:stage_cutoff}') PURGE;
ALTER TABLE synth_stage.transactions_stg DROP IF EXISTS PARTITION (txn_date < '${hivevar:stage_cutoff}') PURGE;

ALTER TABLE synth_audit.job_run_log DROP IF EXISTS PARTITION (run_date < '${hivevar:audit_cutoff}') PURGE;
ALTER TABLE synth_audit.data_quality_results DROP IF EXISTS PARTITION (run_date < '${hivevar:audit_cutoff}') PURGE;
