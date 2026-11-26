CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.fact_application (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING,
  source_system STRING
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_features/fact_application';
