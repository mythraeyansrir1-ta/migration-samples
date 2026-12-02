-- SQL Server (SynthIQ): job run audit rows pushed from SYNTH_AUDIT.aud_job_runs.
CREATE OR ALTER PROCEDURE dbo.usp_IQ_JobRuns_Merge
AS
BEGIN
    SET NOCOUNT ON;
    MERGE rpt.JobRuns AS tgt
    USING (SELECT job_nm, run_id, start_ts, end_ts, status_cd, row_cnt, business_date FROM dbo.IQ_JobRuns) AS src
       ON tgt.run_id = src.run_id AND tgt.job_nm = src.job_nm
    WHEN MATCHED THEN
        UPDATE SET end_ts = src.end_ts, status_cd = src.status_cd, row_cnt = src.row_cnt
    WHEN NOT MATCHED THEN
        INSERT (job_nm, run_id, start_ts, end_ts, status_cd, row_cnt, business_date)
        VALUES (src.job_nm, src.run_id, src.start_ts, src.end_ts, src.status_cd, src.row_cnt, src.business_date);

    UPDATE rpt.JobRuns SET status_cd = 'F'
    WHERE status_cd = 'S' AND start_ts < DATEADD(HOUR, -12, SYSUTCDATETIME());
END
GO
