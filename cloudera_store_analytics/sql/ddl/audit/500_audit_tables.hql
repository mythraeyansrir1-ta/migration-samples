-- =====================================================================================================================
-- sql/ddl/audit/500_audit_tables.hql
--
-- Audit tables: job run log, data quality results, row count reconciliation, SLA breach log.
--
--   table                      storage                          writer
--   -------------------------  -------------------------------  ----------------------------------------------------
--   job_run_log                external Parquet, run_dt         common/audit.py AuditLogger (every job, start + finish)
--   dq_check_results           external Parquet, check_dt       monitoring/dq_runner.py, schema_drift_detector.py,
--                                                               partition_health_checker.py, model_drift_monitor.py
--   row_count_reconciliation   external Parquet, business_dt    monitoring/row_count_reconciler.py
--   sla_breach_log             managed ORC, Hive ACID, sla_dt   monitoring/sla_monitor.py (INSERT ... VALUES through
--                                                               beeline), sql/maintenance/audit_retention_purge.hql
--
-- sla_breach_log is the only Hive ACID table of the platform. Spark 2.4 can neither write nor reliably read ACID
-- tables, so the SLA monitor and the audit report go through beeline, and Impala does not query it at all.
-- Hive 2.1 requires ACID tables to be managed, bucketed and stored as ORC, and the session needs the DbTxnManager.
-- Retention is retention.audit_days (730), enforced by sql/maintenance/audit_retention_purge.hql.
--
-- Change history
--   2021-03-15  PQS  RDE-1102  synth_audit: job_run_log, dq_check_results and sla_breach_log
--   2021-04-19  PQS  RDE-1137  row_count_reconciliation
--   2021-09-06  PQS  RDE-1371  job_run_log.oozie_workflow_id and submitted_by
--   2022-06-13  ORF  RDE-1719  sla_breach_log compaction thresholds, the monthly purge left thousands of deltas
--   2023-09-11  HVL  RDE-2290  audit retention 730 days (retention.audit_days)
-- =====================================================================================================================

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

USE synth_audit;

-- ---------------------------------------------------------------------------------------------------------------------
-- job_run_log
--   Grain    : one row per job run, appended at start (status RUNNING) and at finish (final status)
--   Readers  : monitoring/sla_monitor.py, monitoring/job_metrics_collector.py, monitoring/audit_report.py,
--              scripts/replay_failed_partitions.py
--   Notes    : every job appends two tiny files per run, the run_dt partitions are compacted by
--              sql/maintenance/compact_small_files.hql the next day. Latest status of a run = max(load_ts).
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_audit.job_run_log (
    run_id                      STRING          COMMENT 'Unique id of the job run (common/audit.py new_run_id)',
    job_name                    STRING          COMMENT 'Job name, for example build_fact_sales or stage_pos_transactions',
    pipeline                    STRING          COMMENT 'Pipeline of the job, for example daily_sales or customer_360',
    env                         STRING          COMMENT 'Environment: dev, qa or prod',
    status                      STRING          COMMENT 'Run status: RUNNING, SUCCESS, FAILED, SKIPPED or PARTIAL',
    run_date                    STRING          COMMENT 'Business date processed by the run (YYYY-MM-DD)',
    start_ts                    TIMESTAMP       COMMENT 'Start time of the run',
    end_ts                      TIMESTAMP       COMMENT 'End time of the run, null while running',
    duration_sec                BIGINT          COMMENT 'Run time in seconds, null while running',
    input_tables                ARRAY<STRING>   COMMENT 'Tables declared as inputs of the job',
    output_tables               ARRAY<STRING>   COMMENT 'Tables declared as outputs of the job',
    metrics                     MAP<STRING,STRING> COMMENT 'Metrics returned by the job (row counts, rejects, timings) as text',
    error_message               STRING          COMMENT 'Error message of a failed run, null otherwise',
    yarn_app_id                 STRING          COMMENT 'YARN application id of the Spark application',
    oozie_workflow_id           STRING          COMMENT 'Oozie workflow id when launched by Oozie, null for manual runs',
    submitted_by                STRING          COMMENT 'Kerberos principal or OS user that submitted the run',
    load_ts                     TIMESTAMP       COMMENT 'Time the audit record was written'
)
COMMENT 'Audit trail of every job run with status, timings, declared lineage and metrics'
PARTITIONED BY (
    run_dt                      STRING          COMMENT 'Date of the run (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/audit/job_run_log'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- dq_check_results
--   Grain    : one row per executed rule and check run
--   Readers  : v_dq_failures_recent, monitoring/audit_report.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_audit.dq_check_results (
    check_id                    STRING          COMMENT 'Unique id of the check result',
    run_id                      STRING          COMMENT 'Run id of the job that executed the check, joins to job_run_log',
    rule_id                     STRING          COMMENT 'Rule id from config/dq_rules.yaml',
    rule_type                   STRING          COMMENT 'Rule type, for example NOT_NULL, UNIQUE, RANGE, FRESHNESS or CUSTOM_SQL',
    table_name                  STRING          COMMENT 'Checked table, database qualified',
    column_name                 STRING          COMMENT 'Checked column, null for table level rules',
    severity                    STRING          COMMENT 'Rule severity: INFO, WARN or CRITICAL',
    status                      STRING          COMMENT 'Result: PASS, WARN, FAIL, or ERROR when the rule could not run',
    observed_value              DOUBLE          COMMENT 'Measured value, for example null ratio, row count or age in hours',
    threshold_value             DOUBLE          COMMENT 'Threshold the observed value was compared with',
    failed_row_count            BIGINT          COMMENT 'Rows violating the rule',
    total_row_count             BIGINT          COMMENT 'Rows checked',
    sample_failures             ARRAY<STRING>   COMMENT 'Sample of offending values or keys, at most dq.sample_failures (20)',
    details                     MAP<STRING,STRING> COMMENT 'Rule specific details, for example the partition checked',
    checked_ts                  TIMESTAMP       COMMENT 'Time the check ran',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Data quality rule results of every DQ run, schema drift, partition health, freshness and model drift checks'
PARTITIONED BY (
    check_dt                    STRING          COMMENT 'Business date the check ran for (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/audit/dq_check_results'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- row_count_reconciliation
--   Grain    : one row per feed, layer pair (control to raw, raw to stage, stage to core) and business date
--   Readers  : monitoring/audit_report.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_audit.row_count_reconciliation (
    recon_id                    STRING          COMMENT 'Unique id of the reconciliation record',
    feed_name                   STRING          COMMENT 'Feed name from config/feeds.yaml, for example pos_transactions',
    source_layer                STRING          COMMENT 'Layer of the source count: control, raw, stage or core',
    target_layer                STRING          COMMENT 'Layer of the target count: raw, stage or core',
    source_object               STRING          COMMENT 'Control file, ingest stats file or table the source count came from',
    target_object               STRING          COMMENT 'Table or partition the target count came from',
    source_count                BIGINT          COMMENT 'Records counted at the source',
    target_count                BIGINT          COMMENT 'Records counted at the target',
    reject_count                BIGINT          COMMENT 'Records rejected between source and target',
    variance                    BIGINT          COMMENT 'source_count minus target_count minus reject_count',
    variance_pct                DOUBLE          COMMENT 'variance over source_count in percent',
    tolerance_pct               DOUBLE          COMMENT 'Accepted variance in percent for the feed',
    status                      STRING          COMMENT 'Result: PASS, WARN or FAIL',
    checked_ts                  TIMESTAMP       COMMENT 'Time the reconciliation ran',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Record count reconciliation between control files, raw, stage and core per feed and business date'
PARTITIONED BY (
    business_dt                 STRING          COMMENT 'Business date reconciled (YYYY-MM-DD)'
)
STORED AS PARQUET
LOCATION '/data/synthmart/audit/row_count_reconciliation'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- sla_breach_log
--   Grain    : one row per detected SLA breach
--   Readers  : monitoring/audit_report.py (through beeline)
--   Notes    : rows are inserted one statement per breach by SlaMonitorJob, closed by UPDATE when the job finally
--              completes, auto-closed and purged by the monthly retention script. Every one of those statements
--              creates a delta directory, minor compaction keeps the partition readable.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_audit.sla_breach_log (
    breach_id                   STRING          COMMENT 'Unique id of the breach',
    pipeline                    STRING          COMMENT 'Pipeline of the breached SLA',
    job_name                    STRING          COMMENT 'Job of the breached SLA, null for pipeline level SLAs',
    sla_type                    STRING          COMMENT 'Breached SLA type from config/sla.yaml: late start, late end, duration or freshness',
    expected_ts                 TIMESTAMP       COMMENT 'Time the SLA expected the start, end or data',
    actual_ts                   TIMESTAMP       COMMENT 'Time it actually happened, null when still missing at check time',
    delay_minutes               INT             COMMENT 'Minutes between expected_ts and actual_ts, or the check time when still missing',
    severity                    STRING          COMMENT 'Breach severity: INFO, WARN or CRITICAL',
    notified_channels           ARRAY<STRING>   COMMENT 'Channels alerted: email, pagerduty, webhook',
    ticket_ref                  STRING          COMMENT 'Incident or ticket reference, AUTO-CLOSED for breaches closed by the retention purge',
    resolved_flag               BOOLEAN         COMMENT 'True once the breach is closed',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was inserted'
)
COMMENT 'SLA breaches of pipelines and jobs, maintained with Hive ACID inserts, updates and deletes'
PARTITIONED BY (
    sla_dt                      STRING          COMMENT 'Date of the SLA window (YYYY-MM-DD)'
)
CLUSTERED BY (breach_id) INTO 4 BUCKETS
STORED AS ORC
TBLPROPERTIES (
    'transactional'='true',
    'orc.compress'='ZLIB'
);

-- RDE-1719: compact after 4 deltas instead of the metastore default of 10
ALTER TABLE synth_audit.sla_breach_log SET TBLPROPERTIES (
    'compactorthreshold.hive.compactor.delta.num.threshold'='4',
    'compactorthreshold.hive.compactor.delta.pct.threshold'='0.5'
);

-- RDE-2290: retention marker read by the audit report
ALTER TABLE synth_audit.job_run_log SET TBLPROPERTIES ('synthmart.retention.days'='730');
ALTER TABLE synth_audit.dq_check_results SET TBLPROPERTIES ('synthmart.retention.days'='730');
ALTER TABLE synth_audit.row_count_reconciliation SET TBLPROPERTIES ('synthmart.retention.days'='730');
ALTER TABLE synth_audit.sla_breach_log SET TBLPROPERTIES ('synthmart.retention.days'='730');
