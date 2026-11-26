-- Daily summary of rejected landing records by source and reason.
-- Variables: ${hivevar:run_date}

SELECT r.source_name,
       REGEXP_EXTRACT(r.reject_reason, '^([A-Z_]+)', 1)   AS reason_code,
       COUNT(*)                                           AS rejected_rows,
       MIN(r.rejected_ts)                                 AS first_rejected_ts,
       MAX(r.rejected_ts)                                 AS last_rejected_ts,
       SUBSTR(MAX(r.record_payload), 1, 200)              AS sample_payload
FROM synth_stage.rejected_records r
WHERE r.load_date = '${hivevar:run_date}'
GROUP BY r.source_name, REGEXP_EXTRACT(r.reject_reason, '^([A-Z_]+)', 1)
HAVING COUNT(*) > 0
ORDER BY rejected_rows DESC;
