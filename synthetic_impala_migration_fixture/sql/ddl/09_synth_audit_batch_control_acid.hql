-- SYNTH_AUDIT batch control (Hive ACID / transactional)
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/09_synth_audit_batch_control_acid.hql

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;
SET hive.enforce.bucketing=true;

-- Hive ACID control table tracking open/closed ingestion batches.
CREATE TABLE IF NOT EXISTS synth_audit.batch_control (
    batch_id STRING,
    source_name STRING,
    business_date STRING,
    status STRING,
    record_count BIGINT,
    opened_ts TIMESTAMP,
    closed_ts TIMESTAMP
)
COMMENT 'Hive ACID control table tracking open/closed ingestion batches.'
CLUSTERED BY (batch_id) SORTED BY (batch_id) INTO 4 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/batch_control'
TBLPROPERTIES ('transactional' = 'true', 'orc.compress' = 'SNAPPY');
