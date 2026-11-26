CREATE TABLE IF NOT EXISTS SYNTH_FEATURES.customer_features_daily (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING,
  source_system STRING
) PARTITIONED BY (load_date STRING) STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_features/customer_features_daily';
