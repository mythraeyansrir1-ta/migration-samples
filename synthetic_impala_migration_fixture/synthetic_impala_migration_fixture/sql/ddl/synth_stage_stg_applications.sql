CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_applications (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_stage/stg_applications';
