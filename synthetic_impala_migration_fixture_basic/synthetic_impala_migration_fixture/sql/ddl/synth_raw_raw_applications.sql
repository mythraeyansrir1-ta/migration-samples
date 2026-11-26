CREATE TABLE IF NOT EXISTS SYNTH_RAW.raw_applications (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_raw/raw_applications';
