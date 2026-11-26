CREATE TABLE IF NOT EXISTS SYNTH_FEATURES.fact_interaction (
  record_id STRING,
  customer_id STRING,
  account_id STRING,
  event_ts TIMESTAMP
)  STORED AS TEXTFILE
LOCATION '/warehouse/synthetic/synth_features/fact_interaction';
