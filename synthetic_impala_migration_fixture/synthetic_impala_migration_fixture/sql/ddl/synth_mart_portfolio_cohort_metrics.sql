CREATE TABLE IF NOT EXISTS SYNTH_MART.portfolio_cohort_metrics (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP,
  amount DECIMAL(18,2)
)  STORED AS PARQUET
LOCATION '/warehouse/synthetic/synth_mart/portfolio_cohort_metrics';
