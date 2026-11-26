CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.pipeline_run_audit (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_audit/pipeline_run_audit';
