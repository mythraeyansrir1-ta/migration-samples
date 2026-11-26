-- Hive table and column statistics for the core layer (CBO input).
-- Variables: ${hivevar:run_date}

ANALYZE TABLE synth_core.dim_customer COMPUTE STATISTICS;
ANALYZE TABLE synth_core.dim_customer COMPUTE STATISTICS FOR COLUMNS customer_sk, customer_id, segment, is_current;
ANALYZE TABLE synth_core.dim_account COMPUTE STATISTICS FOR COLUMNS account_sk, account_id, product_code, status;
ANALYZE TABLE synth_core.dim_product COMPUTE STATISTICS FOR COLUMNS;
ANALYZE TABLE synth_core.fact_transaction PARTITION (txn_date='${hivevar:run_date}') COMPUTE STATISTICS;
ANALYZE TABLE synth_core.fact_transaction PARTITION (txn_date='${hivevar:run_date}')
  COMPUTE STATISTICS FOR COLUMNS account_sk, merchant_sk, amount_base, channel;
ANALYZE TABLE synth_core.snap_account_daily PARTITION (snapshot_date='${hivevar:run_date}') COMPUTE STATISTICS;
