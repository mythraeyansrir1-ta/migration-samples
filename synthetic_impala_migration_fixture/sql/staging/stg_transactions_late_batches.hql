-- Replay late-arriving transaction batches: rows delivered on ${hivevar:run_date}
-- whose business date is earlier land in older txn_date partitions.
-- Dynamic partitions on (txn_date, batch_id).

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=2000;
SET hive.optimize.sort.dynamic.partition=true;

INSERT OVERWRITE TABLE synth_stage.transactions_stg PARTITION (txn_date, batch_id)
SELECT t.txn_id,
       t.account_id,
       NULLIF(t.merchant_id, '')                              AS merchant_id,
       CAST(t.txn_ts AS TIMESTAMP)                            AS txn_ts,
       CAST(t.amount AS DECIMAL(18,2))                        AS amount,
       UPPER(t.currency_code)                                 AS currency_code,
       UPPER(t.channel)                                       AS channel,
       UPPER(t.txn_type)                                      AS txn_type,
       UPPER(t.status)                                        AS status,
       CURRENT_TIMESTAMP                                      AS ingest_ts,
       TO_DATE(t.txn_ts)                                      AS txn_date,
       t.batch_id
FROM synth_raw.transactions_raw t
WHERE t.load_date = '${hivevar:run_date}'
  AND TO_DATE(t.txn_ts) < t.load_date
  AND t.txn_id IS NOT NULL;
