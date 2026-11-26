# SYNTH_AUDIT

Job audit, reconciliation and control tables.

_Synthetic data dictionary. Every column below is fictional._

## synth_audit.job_run_log

One row per job execution.

- Type: managed (TEXTFILE)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/job_run_log`
- Partitioned by: `run_date`
- DDL: `sql/ddl/08_synth_audit_tables.hql`

| column | type |
|---|---|
| run_id | `STRING` |
| job_name | `STRING` |
| status | `STRING` |
| start_ts | `TIMESTAMP` |
| end_ts | `TIMESTAMP` |
| rows_written | `BIGINT` |
| error_message | `STRING` |
| host | `STRING` |

## synth_audit.row_count_reconciliation

Source vs target row counts per partition.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/row_count_reconciliation`
- Partitioned by: `run_date`
- DDL: `sql/ddl/08_synth_audit_tables.hql`

| column | type |
|---|---|
| source_table | `STRING` |
| target_table | `STRING` |
| partition_value | `STRING` |
| source_rows | `BIGINT` |
| target_rows | `BIGINT` |
| diff | `BIGINT` |
| status | `STRING` |

## synth_audit.data_quality_results

Data quality rule outcomes per table.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/data_quality_results`
- Partitioned by: `run_date`
- DDL: `sql/ddl/08_synth_audit_tables.hql`

| column | type |
|---|---|
| table_name | `STRING` |
| rule_results | `ARRAY<STRUCT<rule_name:STRING,passed:BOOLEAN,failed_rows:BIGINT>>` |
| checked_ts | `TIMESTAMP` |
| overall_status | `STRING` |

## synth_audit.batch_control

Hive ACID control table tracking open/closed ingestion batches.

- Type: managed (ORC)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/batch_control`
- Bucketed by: batch_id into 4 buckets
- DDL: `sql/ddl/09_synth_audit_batch_control_acid.hql`

| column | type |
|---|---|
| batch_id | `STRING` |
| source_name | `STRING` |
| business_date | `STRING` |
| status | `STRING` |
| record_count | `BIGINT` |
| opened_ts | `TIMESTAMP` |
| closed_ts | `TIMESTAMP` |

## synth_audit.schema_drift_events

Detected source schema changes.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/schema_drift_events`
- Partitioned by: `run_date`
- DDL: `sql/ddl/08_synth_audit_tables.hql`

| column | type |
|---|---|
| table_name | `STRING` |
| column_name | `STRING` |
| change_type | `STRING` |
| expected_type | `STRING` |
| observed_type | `STRING` |
| detected_ts | `TIMESTAMP` |

## synth_audit.model_monitoring_metrics

Model drift and performance metrics.

- Type: managed (PARQUET)
- HDFS location: `/warehouse/tablespace/managed/hive/synth_audit.db/model_monitoring_metrics`
- Partitioned by: `metric_date`
- DDL: `sql/ddl/08_synth_audit_tables.hql`

| column | type |
|---|---|
| model_name | `STRING` |
| model_version | `STRING` |
| metric_name | `STRING` |
| metric_value | `DOUBLE` |
| segment | `STRING` |

## synth_audit.vw_latest_job_status

Most recent run per job.

- Type: view (VIEW)
- DDL: `sql/views/audit_vw_latest_job_status.hql`

| column | type |
|---|---|
| job_name | `STRING` |
| run_id | `STRING` |
| status | `STRING` |
| start_ts | `TIMESTAMP` |
| end_ts | `TIMESTAMP` |
| run_date | `STRING` |
