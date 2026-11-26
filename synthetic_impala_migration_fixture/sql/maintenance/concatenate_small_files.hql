-- Small-file housekeeping.
-- ORC tables can be merged in place with CONCATENATE; Parquet partitions are
-- rewritten with an INSERT OVERWRITE ... DISTRIBUTE BY.
-- Variables: ${hivevar:run_date}

ALTER TABLE synth_stage.products_stg CONCATENATE;

SET hive.merge.mapfiles=true;
SET hive.merge.mapredfiles=true;
SET hive.merge.smallfiles.avgsize=134217728;
SET hive.merge.size.per.task=268435456;

INSERT OVERWRITE TABLE synth_core.fact_transaction PARTITION (txn_date='${hivevar:run_date}')
SELECT txn_id, account_sk, customer_sk, merchant_sk, txn_ts, amount_local, currency_code,
       amount_base, channel, txn_type, status, is_reversal, load_batch_id
FROM synth_core.fact_transaction
WHERE txn_date = '${hivevar:run_date}'
DISTRIBUTE BY PMOD(HASH(account_sk), 8);
