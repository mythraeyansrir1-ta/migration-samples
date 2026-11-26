CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.customer_features_monthly (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_mart/customer_features_monthly';
