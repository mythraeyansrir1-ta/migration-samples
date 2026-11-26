CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.customer_identity_map (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING
) PARTITIONED BY (load_date STRING) STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_features/customer_identity_map';
