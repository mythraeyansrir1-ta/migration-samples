-- =====================================================================================================================
-- sql/maintenance/audit_retention_purge.hql
--
-- Monthly retention of the audit layer (wf_maintenance_monthly, hive2 action, after drop_expired_partitions.hql).
--
--   sla_breach_log             Hive ACID: auto-close stale open breaches (UPDATE), delete expired and short lived
--                              informational rows (DELETE), then drop partitions past the hard retention
--   job_run_log, dq_check_results, row_count_reconciliation
--                              external Parquet: partitions older than the audit retention are dropped, HDFS
--                              directories are removed by run_maintenance.py --action purge_partitions
--
-- Parameters (beeline --hivevar NAME=VALUE):
--   run_dt                 YYYY-MM-DD, date of the maintenance run, written into the auto-close ticket reference
--   audit_cutoff_dt        YYYY-MM-DD, run_dt minus retention.audit_days (730), exclusive
--   info_cutoff_dt         YYYY-MM-DD, run_dt minus 90 days, INFO breaches older than this are deleted
--   auto_close_before_dt   YYYY-MM-DD, run_dt minus 30 days, breaches still open before this date are closed
--
--   beeline -u <hs2-jdbc-url> --hivevar run_dt=2024-02-04 --hivevar audit_cutoff_dt=2022-02-05 \
--           --hivevar info_cutoff_dt=2023-11-06 --hivevar auto_close_before_dt=2024-01-05 -f audit_retention_purge.hql
--
-- Must run in Hive (beeline): Spark 2.4 cannot execute UPDATE or DELETE on ACID tables, SqlRunner refuses them.
-- Every UPDATE/DELETE writes delta directories per touched partition and bucket. The compactor picks them up with
-- the thresholds set on the table (500_audit_tables.hql), the last statement only lists the queue for the log.
-- Order matters: closing before deleting keeps an open breach from being deleted without a ticket trail.
--
-- Change history
--   2021-04-06  PQS  RDE-1125  first version (partition drops only)
--   2021-11-15  PQS  RDE-1468  auto-close of breaches that stayed open for more than 30 days
--   2022-06-13  ORF  RDE-1719  INFO breaches kept 90 days only, compaction queue listed at the end
--   2023-09-11  HVL  RDE-2290  retention.audit_days 730
-- =====================================================================================================================

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.enforce.bucketing=true;
SET mapreduce.job.queuename=root.synthmart.etl;

-- ---------------------------------------------------------------------------------------------------------------------
-- 1. auto-close breaches nobody closed within 30 days (job reruns that never updated their breach)
-- ---------------------------------------------------------------------------------------------------------------------
UPDATE synth_audit.sla_breach_log
   SET resolved_flag = true,
       ticket_ref = COALESCE(ticket_ref, CONCAT('AUTO-CLOSED-', '${hivevar:run_dt}'))
 WHERE sla_dt < '${hivevar:auto_close_before_dt}'
   AND (resolved_flag = false OR resolved_flag IS NULL);

-- ---------------------------------------------------------------------------------------------------------------------
-- 2. informational breaches are only kept 90 days
-- ---------------------------------------------------------------------------------------------------------------------
DELETE FROM synth_audit.sla_breach_log
 WHERE sla_dt < '${hivevar:info_cutoff_dt}'
   AND severity = 'INFO'
   AND resolved_flag = true;

-- ---------------------------------------------------------------------------------------------------------------------
-- 3. resolved breaches past the audit retention
-- ---------------------------------------------------------------------------------------------------------------------
DELETE FROM synth_audit.sla_breach_log
 WHERE sla_dt < '${hivevar:audit_cutoff_dt}'
   AND resolved_flag = true;

-- the partitions are empty now apart from delete deltas, drop them so the compactor has nothing left to merge
ALTER TABLE synth_audit.sla_breach_log DROP IF EXISTS PARTITION (sla_dt < '${hivevar:audit_cutoff_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- 4. external audit tables
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_audit.job_run_log DROP IF EXISTS PARTITION (run_dt < '${hivevar:audit_cutoff_dt}');
ALTER TABLE synth_audit.dq_check_results DROP IF EXISTS PARTITION (check_dt < '${hivevar:audit_cutoff_dt}');
ALTER TABLE synth_audit.row_count_reconciliation DROP IF EXISTS PARTITION (business_dt < '${hivevar:audit_cutoff_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- 5. log what the purge left behind for the compactor and what is still open
-- ---------------------------------------------------------------------------------------------------------------------
SHOW COMPACTIONS;

SELECT sla_dt, severity, COUNT(*) AS open_breaches
FROM synth_audit.sla_breach_log
WHERE resolved_flag = false
GROUP BY sla_dt, severity
ORDER BY sla_dt, severity;
