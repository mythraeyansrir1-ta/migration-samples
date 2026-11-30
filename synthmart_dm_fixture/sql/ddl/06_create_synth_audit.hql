-- DDL for SYNTH_AUDIT. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/06_create_synth_audit.hql -hivevar env=dev

CREATE DATABASE IF NOT EXISTS SYNTH_AUDIT LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db';

-- Job run log
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_job_runs (
    job_nm STRING,
    run_id STRING,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    status_cd STRING,
    row_cnt BIGINT,
    business_date STRING
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_job_runs'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Row counts per table and date
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_row_counts (
    table_nm STRING,
    business_date STRING,
    row_cnt BIGINT,
    check_ts TIMESTAMP
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_row_counts'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Model performance metrics
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_model_metrics (
    model_nm STRING,
    model_version STRING,
    metric_nm STRING,
    metric_val DOUBLE
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_model_metrics'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- PSI and CSI
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_psi_csi (
    model_nm STRING,
    feature_nm STRING,
    psi_val DOUBLE,
    csi_val DOUBLE,
    bin_cnt TINYINT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_psi_csi'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Source/target reconciliation
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_reconciliation (
    table_nm STRING,
    business_date STRING,
    src_cnt BIGINT,
    tgt_cnt BIGINT,
    src_sum DECIMAL(22,2),
    tgt_sum DECIMAL(22,2),
    is_match TINYINT
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_reconciliation'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- whylogs-style drift profiles
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_drift_profiles (
    model_nm STRING,
    feature_nm STRING,
    profile_json STRING
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_drift_profiles'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

