CREATE TABLE IF NOT EXISTS SYNTH_CORE.dim_customer (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
) PARTITIONED BY (load_date STRING) STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_core/dim_customer';
