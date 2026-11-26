CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_AUDIT.reconciliation_control (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
) PARTITIONED BY (load_date STRING) STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_audit/reconciliation_control';
