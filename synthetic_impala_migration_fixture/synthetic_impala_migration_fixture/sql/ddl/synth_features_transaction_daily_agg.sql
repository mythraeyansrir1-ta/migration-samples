CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.transaction_daily_agg (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_features/transaction_daily_agg';
