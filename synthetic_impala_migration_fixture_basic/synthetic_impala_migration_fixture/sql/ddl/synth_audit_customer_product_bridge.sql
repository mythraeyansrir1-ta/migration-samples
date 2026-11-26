CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.customer_product_bridge (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_audit/customer_product_bridge';
