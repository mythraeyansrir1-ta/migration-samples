CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_STAGE.raw_card_events (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_stage/raw_card_events';
