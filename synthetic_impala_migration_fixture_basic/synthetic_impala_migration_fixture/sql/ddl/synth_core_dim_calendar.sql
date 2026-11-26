CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.dim_calendar (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_core/dim_calendar';
