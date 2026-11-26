-- Sample templated HiveQL used by tests (synthetic).
SET hive.exec.dynamic.partition.mode=nonstrict;

SELECT status, COUNT(*) AS runs
FROM ${hivevar:audit_db}.job_run_log
WHERE run_date = '${run_date}'
GROUP BY status;

-- second statement
SELECT job_name
FROM ${hivevar:audit_db}.job_run_log
WHERE run_date = '${run_date}' AND status = 'FAILED';
