-- Row-count reconciliation stage -> core for one business date.
-- Variables: ${hivevar:run_date}

INSERT INTO TABLE synth_audit.row_count_reconciliation PARTITION (run_date='${hivevar:run_date}')
SELECT 'synth_stage.transactions_stg'    AS source_table,
       'synth_core.fact_transaction'     AS target_table,
       '${hivevar:run_date}'             AS partition_value,
       s.cnt                             AS source_rows,
       t.cnt                             AS target_rows,
       s.cnt - t.cnt                     AS diff,
       CASE WHEN s.cnt = t.cnt THEN 'MATCH' ELSE 'MISMATCH' END AS status
FROM (SELECT COUNT(*) AS cnt FROM synth_stage.transactions_stg WHERE txn_date = '${hivevar:run_date}') s
CROSS JOIN (SELECT COUNT(*) AS cnt FROM synth_core.fact_transaction WHERE txn_date = '${hivevar:run_date}') t
UNION ALL
SELECT 'synth_stage.interactions_stg',
       'synth_core.fact_interaction',
       '${hivevar:run_date}',
       s.cnt, t.cnt, s.cnt - t.cnt,
       CASE WHEN s.cnt = t.cnt THEN 'MATCH' ELSE 'MISMATCH' END
FROM (SELECT COUNT(*) AS cnt FROM synth_stage.interactions_stg WHERE event_date = '${hivevar:run_date}') s
CROSS JOIN (SELECT COUNT(*) AS cnt FROM synth_core.fact_interaction WHERE event_date = '${hivevar:run_date}') t;
