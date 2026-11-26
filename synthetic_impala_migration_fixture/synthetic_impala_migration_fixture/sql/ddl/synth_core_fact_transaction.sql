CREATE TABLE IF NOT EXISTS SYNTH_CORE.fact_transaction (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
) PARTITIONED BY (load_date STRING) STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_core/fact_transaction';
