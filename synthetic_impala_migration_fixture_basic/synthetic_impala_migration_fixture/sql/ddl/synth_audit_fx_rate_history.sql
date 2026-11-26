CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_AUDIT.fx_rate_history (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_audit/fx_rate_history';
