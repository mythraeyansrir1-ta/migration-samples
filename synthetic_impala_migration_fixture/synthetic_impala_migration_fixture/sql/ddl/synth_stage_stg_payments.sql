CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_STAGE.stg_payments (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2),
  status STRING,
  source_system STRING
) PARTITIONED BY (load_date STRING) STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_stage/stg_payments';
