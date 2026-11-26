CREATE TABLE IF NOT EXISTS SYNTH_MART.portfolio_exposure_monthly (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
) PARTITIONED BY (load_date STRING) STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_mart/portfolio_exposure_monthly';
