CREATE TABLE IF NOT EXISTS SYNTH_MART.fraud_case_queue (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING,
  source_system STRING
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_mart/fraud_case_queue';
