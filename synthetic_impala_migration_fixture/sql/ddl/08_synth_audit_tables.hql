-- SYNTH_AUDIT audit tables
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/08_synth_audit_tables.hql

-- One row per job execution.
CREATE TABLE IF NOT EXISTS synth_audit.job_run_log (
    run_id STRING,
    job_name STRING,
    status STRING,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    rows_written BIGINT,
    error_message STRING,
    host STRING
)
COMMENT 'One row per job execution.'
PARTITIONED BY (run_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\001' COLLECTION ITEMS TERMINATED BY '\002' MAP KEYS TERMINATED BY '\003'
STORED AS TEXTFILE
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/job_run_log';

-- Source vs target row counts per partition.
CREATE TABLE IF NOT EXISTS synth_audit.row_count_reconciliation (
    source_table STRING,
    target_table STRING,
    partition_value STRING,
    source_rows BIGINT,
    target_rows BIGINT,
    diff BIGINT,
    status STRING
)
COMMENT 'Source vs target row counts per partition.'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/row_count_reconciliation';

-- Data quality rule outcomes per table.
CREATE TABLE IF NOT EXISTS synth_audit.data_quality_results (
    table_name STRING,
    rule_results ARRAY<STRUCT<rule_name:STRING,passed:BOOLEAN,failed_rows:BIGINT>>,
    checked_ts TIMESTAMP,
    overall_status STRING
)
COMMENT 'Data quality rule outcomes per table.'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/data_quality_results';

-- Detected source schema changes.
CREATE TABLE IF NOT EXISTS synth_audit.schema_drift_events (
    table_name STRING,
    column_name STRING,
    change_type STRING,
    expected_type STRING,
    observed_type STRING,
    detected_ts TIMESTAMP
)
COMMENT 'Detected source schema changes.'
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/schema_drift_events';

-- Model drift and performance metrics.
CREATE TABLE IF NOT EXISTS synth_audit.model_monitoring_metrics (
    model_name STRING,
    model_version STRING,
    metric_name STRING,
    metric_value DOUBLE,
    segment STRING
)
COMMENT 'Model drift and performance metrics.'
PARTITIONED BY (metric_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/model_monitoring_metrics';
