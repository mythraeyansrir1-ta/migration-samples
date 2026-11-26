CREATE TABLE IF NOT EXISTS SYNTH_RAW.raw_customers (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_raw/raw_customers';
