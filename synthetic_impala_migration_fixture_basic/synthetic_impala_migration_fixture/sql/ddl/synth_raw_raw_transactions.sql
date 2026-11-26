CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_transactions (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
) PARTITIONED BY (load_date STRING) STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_raw/raw_transactions';
