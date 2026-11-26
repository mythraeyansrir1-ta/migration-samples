CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_STAGE.stg_customers (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_stage/stg_customers';
