-- Batch control on the transactional (ACID) table: close finished batches with
-- MERGE, then request a major compaction to fold the delta directories.
-- Spark 2.4 cannot write Hive ACID tables, so this runs through beeline.
-- Variables: ${hivevar:run_date}

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

MERGE INTO synth_audit.batch_control AS tgt
USING (
    SELECT batch_id, COUNT(*) AS record_count
    FROM synth_stage.transactions_stg
    WHERE txn_date = '${hivevar:run_date}'
    GROUP BY batch_id
) src
ON tgt.batch_id = src.batch_id
WHEN MATCHED AND tgt.status = 'OPEN' THEN
    UPDATE SET status = 'CLOSED', record_count = src.record_count, closed_ts = CURRENT_TIMESTAMP
WHEN NOT MATCHED THEN
    INSERT VALUES (src.batch_id, 'transactions', '${hivevar:run_date}', 'CLOSED', src.record_count,
                   CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

DELETE FROM synth_audit.batch_control
WHERE status = 'ABANDONED' AND business_date < DATE_SUB('${hivevar:run_date}', 90);

ALTER TABLE synth_audit.batch_control COMPACT 'major';
SHOW COMPACTIONS;
