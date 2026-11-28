# `synth_audit` — data dictionary

Audit layer. Job run log, data-quality results, row-count reconciliation and SLA breach tracking.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`job_run_log`](#synth_auditjob_run_log) | external | PARQUET | run_dt | — | `/data/synthmart/audit/job_run_log` |
| [`dq_check_results`](#synth_auditdq_check_results) | external | PARQUET | check_dt | — | `/data/synthmart/audit/dq_check_results` |
| [`row_count_reconciliation`](#synth_auditrow_count_reconciliation) | external | PARQUET | business_dt | — | `/data/synthmart/audit/row_count_reconciliation` |
| [`sla_breach_log`](#synth_auditsla_breach_log) | managed ACID | ORC | sla_dt | breach_id × 4 | `/user/hive/warehouse/synth_audit.db/sla_breach_log` |
| [`v_dq_failures_recent`](#synth_auditv_dq_failures_recent) | view | — | — | — | hive view |

## `synth_audit.job_run_log`

Audit trail of every job run with status, timings, declared lineage and metrics

- **DDL:** `sql/ddl/audit/500_audit_tables.hql`
- **Written by:** `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`
- **Read by:** `scripts/replay_failed_partitions.py`, `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.monitoring.audit_report:AuditReportJob`, `store_analytics.monitoring.job_metrics_collector:JobMetricsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`, `store_analytics.monitoring.sla_monitor:SlaMonitorJob`
- **Pipelines:** data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `run_id` | `STRING` | Unique id of the job run (common/audit.py new_run_id) |
| 2 | `job_name` | `STRING` | Job name, for example build_fact_sales or stage_pos_transactions |
| 3 | `pipeline` | `STRING` | Pipeline of the job, for example daily_sales or customer_360 |
| 4 | `env` | `STRING` | Environment: dev, qa or prod |
| 5 | `status` | `STRING` | Run status: RUNNING, SUCCESS, FAILED, SKIPPED or PARTIAL |
| 6 | `run_date` | `STRING` | Business date processed by the run (YYYY-MM-DD) |
| 7 | `start_ts` | `TIMESTAMP` | Start time of the run |
| 8 | `end_ts` | `TIMESTAMP` | End time of the run, null while running |
| 9 | `duration_sec` | `BIGINT` | Run time in seconds, null while running |
| 10 | `input_tables` | `ARRAY<STRING>` | Tables declared as inputs of the job |
| 11 | `output_tables` | `ARRAY<STRING>` | Tables declared as outputs of the job |
| 12 | `metrics` | `MAP<STRING,STRING>` | Metrics returned by the job (row counts, rejects, timings) as text |
| 13 | `error_message` | `STRING` | Error message of a failed run, null otherwise |
| 14 | `yarn_app_id` | `STRING` | YARN application id of the Spark application |
| 15 | `oozie_workflow_id` | `STRING` | Oozie workflow id when launched by Oozie, null for manual runs |
| 16 | `submitted_by` | `STRING` | Kerberos principal or OS user that submitted the run |
| 17 | `load_ts` | `TIMESTAMP` | Time the audit record was written |
| P | `run_dt` | `STRING` | Date of the run (YYYY-MM-DD) (partition column) |

## `synth_audit.dq_check_results`

Data quality rule results of every DQ run, schema drift, partition health, freshness and model drift checks

- **DDL:** `sql/ddl/audit/500_audit_tables.hql`
- **Written by:** `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.model_drift_monitor:ModelDriftMonitorJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.partition_health_checker:PartitionHealthJob`, `store_analytics.monitoring.schema_drift_detector:SchemaDriftJob`
- **Read by:** `sql/maintenance/compact_small_files.hql`, `sql/views/v_dq_failures_recent.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.monitoring.audit_report:AuditReportJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `check_id` | `STRING` | Unique id of the check result |
| 2 | `run_id` | `STRING` | Run id of the job that executed the check, joins to job_run_log |
| 3 | `rule_id` | `STRING` | Rule id from config/dq_rules.yaml |
| 4 | `rule_type` | `STRING` | Rule type, for example NOT_NULL, UNIQUE, RANGE, FRESHNESS or CUSTOM_SQL |
| 5 | `table_name` | `STRING` | Checked table, database qualified |
| 6 | `column_name` | `STRING` | Checked column, null for table level rules |
| 7 | `severity` | `STRING` | Rule severity: INFO, WARN or CRITICAL |
| 8 | `status` | `STRING` | Result: PASS, WARN, FAIL, or ERROR when the rule could not run |
| 9 | `observed_value` | `DOUBLE` | Measured value, for example null ratio, row count or age in hours |
| 10 | `threshold_value` | `DOUBLE` | Threshold the observed value was compared with |
| 11 | `failed_row_count` | `BIGINT` | Rows violating the rule |
| 12 | `total_row_count` | `BIGINT` | Rows checked |
| 13 | `sample_failures` | `ARRAY<STRING>` | Sample of offending values or keys, at most dq.sample_failures (20) |
| 14 | `details` | `MAP<STRING,STRING>` | Rule specific details, for example the partition checked |
| 15 | `checked_ts` | `TIMESTAMP` | Time the check ran |
| 16 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `check_dt` | `STRING` | Business date the check ran for (YYYY-MM-DD) (partition column) |

## `synth_audit.row_count_reconciliation`

Record count reconciliation between control files, raw, stage and core per feed and business date

- **DDL:** `sql/ddl/audit/500_audit_tables.hql`
- **Written by:** `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Read by:** `store_analytics.monitoring.audit_report:AuditReportJob`
- **Pipelines:** data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `recon_id` | `STRING` | Unique id of the reconciliation record |
| 2 | `feed_name` | `STRING` | Feed name from config/feeds.yaml, for example pos_transactions |
| 3 | `source_layer` | `STRING` | Layer of the source count: control, raw, stage or core |
| 4 | `target_layer` | `STRING` | Layer of the target count: raw, stage or core |
| 5 | `source_object` | `STRING` | Control file, ingest stats file or table the source count came from |
| 6 | `target_object` | `STRING` | Table or partition the target count came from |
| 7 | `source_count` | `BIGINT` | Records counted at the source |
| 8 | `target_count` | `BIGINT` | Records counted at the target |
| 9 | `reject_count` | `BIGINT` | Records rejected between source and target |
| 10 | `variance` | `BIGINT` | source_count minus target_count minus reject_count |
| 11 | `variance_pct` | `DOUBLE` | variance over source_count in percent |
| 12 | `tolerance_pct` | `DOUBLE` | Accepted variance in percent for the feed |
| 13 | `status` | `STRING` | Result: PASS, WARN or FAIL |
| 14 | `checked_ts` | `TIMESTAMP` | Time the reconciliation ran |
| 15 | `load_ts` | `TIMESTAMP` | Time the row was written |
| P | `business_dt` | `STRING` | Business date reconciled (YYYY-MM-DD) (partition column) |

## `synth_audit.sla_breach_log`

SLA breaches of pipelines and jobs, maintained with Hive ACID inserts, updates and deletes

- **DDL:** `sql/ddl/audit/500_audit_tables.hql`
- **Written by:** `sql/maintenance/audit_retention_purge.hql`, `store_analytics.monitoring.sla_monitor:SlaMonitorJob`
- **Read by:** `sql/maintenance/audit_retention_purge.hql`, `store_analytics.monitoring.audit_report:AuditReportJob`, `store_analytics.monitoring.sla_monitor:SlaMonitorJob`
- **Pipelines:** data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `breach_id` | `STRING` | Unique id of the breach |
| 2 | `pipeline` | `STRING` | Pipeline of the breached SLA |
| 3 | `job_name` | `STRING` | Job of the breached SLA, null for pipeline level SLAs |
| 4 | `sla_type` | `STRING` | Breached SLA type from config/sla.yaml: late start, late end, duration or freshness |
| 5 | `expected_ts` | `TIMESTAMP` | Time the SLA expected the start, end or data |
| 6 | `actual_ts` | `TIMESTAMP` | Time it actually happened, null when still missing at check time |
| 7 | `delay_minutes` | `INT` | Minutes between expected_ts and actual_ts, or the check time when still missing |
| 8 | `severity` | `STRING` | Breach severity: INFO, WARN or CRITICAL |
| 9 | `notified_channels` | `ARRAY<STRING>` | Channels alerted: email, pagerduty, webhook |
| 10 | `ticket_ref` | `STRING` | Incident or ticket reference, AUTO-CLOSED for breaches closed by the retention purge |
| 11 | `resolved_flag` | `BOOLEAN` | True once the breach is closed |
| 12 | `load_ts` | `TIMESTAMP` | Time the row was inserted |
| P | `sla_dt` | `STRING` | Date of the SLA window (YYYY-MM-DD) (partition column) |

## `synth_audit.v_dq_failures_recent`

Data quality checks with status FAIL or ERROR during the last 7 days

- **DDL:** `sql/views/v_dq_failures_recent.hql`
- **Built on:** `synth_audit.dq_check_results`
- **Written by:** —
- **Read by:** `store_analytics.monitoring.audit_report:AuditReportJob`
- **Pipelines:** data_quality

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `check_id` | `—` | Unique id of the check result |
| 2 | `run_id` | `—` | Run id of the job that executed the check |
| 3 | `rule_id` | `—` | Rule id from config/dq_rules.yaml |
| 4 | `rule_type` | `—` | Rule type |
| 5 | `table_name` | `—` | Checked table |
| 6 | `column_name` | `—` | Checked column, null for table level rules |
| 7 | `severity` | `—` | Rule severity: INFO, WARN or CRITICAL |
| 8 | `severity_rank` | `—` | Sort key of severity: 1 CRITICAL, 2 WARN, 3 INFO, 9 unknown |
| 9 | `status` | `—` | Result: FAIL or ERROR |
| 10 | `observed_value` | `—` | Measured value |
| 11 | `threshold_value` | `—` | Threshold the observed value was compared with |
| 12 | `failed_row_count` | `—` | Rows violating the rule |
| 13 | `total_row_count` | `—` | Rows checked |
| 14 | `failed_pct` | `—` | failed_row_count over total_row_count in percent |
| 15 | `sample_failures` | `—` | Sample of offending values or keys |
| 16 | `details` | `—` | Rule specific details |
| 17 | `checked_ts` | `—` | Time the check ran |
| 18 | `check_dt` | `—` | Business date the check ran for (YYYY-MM-DD) |

