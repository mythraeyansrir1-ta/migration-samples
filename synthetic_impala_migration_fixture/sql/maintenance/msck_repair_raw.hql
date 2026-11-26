-- Register new landing partitions for the partitioned SYNTH_RAW tables.
-- Run by scripts/hive_cli_msck_repair.sh after landing files arrive.
-- Variables: ${hivevar:run_date}

SET hive.msck.path.validation=ignore;

MSCK REPAIR TABLE synth_raw.accounts_raw;
MSCK REPAIR TABLE synth_raw.customers_raw;
MSCK REPAIR TABLE synth_raw.transactions_raw;
MSCK REPAIR TABLE synth_raw.applications_raw;
MSCK REPAIR TABLE synth_raw.interactions_raw;
MSCK REPAIR TABLE synth_raw.fx_rates_raw;
MSCK REPAIR TABLE synth_raw.bureau_scores_raw;

-- MSCK misses partitions whose directory names are not key=value; the
-- accounts feed sometimes lands a manual re-delivery that needs an explicit add.
ALTER TABLE synth_raw.accounts_raw ADD IF NOT EXISTS
  PARTITION (load_date='${hivevar:run_date}') LOCATION '/data/landing/accounts/load_date=${hivevar:run_date}';
