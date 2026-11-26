-- View synth_audit.vw_latest_job_status
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/views/audit_vw_latest_job_status.hql

CREATE VIEW IF NOT EXISTS synth_audit.vw_latest_job_status AS
SELECT job_name, run_id, status, start_ts, end_ts, run_date
FROM (
    SELECT l.job_name, l.run_id, l.status, l.start_ts, l.end_ts, l.run_date,
           ROW_NUMBER() OVER (PARTITION BY l.job_name ORDER BY l.start_ts DESC) AS rn
    FROM synth_audit.job_run_log l
) ranked
WHERE rn = 1;
