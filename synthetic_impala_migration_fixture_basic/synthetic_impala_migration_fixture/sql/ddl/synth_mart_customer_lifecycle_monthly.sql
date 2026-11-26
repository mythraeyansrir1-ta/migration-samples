CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.customer_lifecycle_monthly (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_mart/customer_lifecycle_monthly';
