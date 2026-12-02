-- SQL Server (SynthIQ). Spark overwrites the staging table dbo.IQ_CustomerSummary through JDBC,
-- then iq_pipelines.run_customer_summary calls this proc to merge into the reporting table.
-- Deployed by the DBA team; kept here so the column list stays next to the Spark job.
CREATE OR ALTER PROCEDURE dbo.usp_IQ_CustomerSummary_Merge
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @bd DATE = (SELECT MAX(CAST(business_date AS DATE)) FROM dbo.IQ_CustomerSummary);

    BEGIN TRAN;
    MERGE rpt.CustomerSummary AS tgt
    USING (
        SELECT cust_id, CBM, segment_cd, total_bal, total_rev_12m, product_cnt, attrition_score,
               ROW_NUMBER() OVER (PARTITION BY cust_id ORDER BY total_bal DESC) AS rn
        FROM dbo.IQ_CustomerSummary
    ) AS src
       ON tgt.cust_id = src.cust_id AND src.rn = 1
    WHEN MATCHED AND (ISNULL(tgt.CBM, '') <> ISNULL(src.CBM, '') OR tgt.total_bal <> src.total_bal
                      OR ISNULL(tgt.attrition_score, -1) <> ISNULL(src.attrition_score, -1)) THEN
        UPDATE SET CBM = src.CBM, segment_cd = src.segment_cd, total_bal = src.total_bal,
                   total_rev_12m = src.total_rev_12m, product_cnt = src.product_cnt,
                   attrition_score = src.attrition_score, business_date = @bd, updated_at = SYSUTCDATETIME()
    WHEN NOT MATCHED BY TARGET AND src.rn = 1 THEN
        INSERT (cust_id, CBM, segment_cd, total_bal, total_rev_12m, product_cnt, attrition_score, business_date, updated_at)
        VALUES (src.cust_id, src.CBM, src.segment_cd, src.total_bal, src.total_rev_12m, src.product_cnt,
                src.attrition_score, @bd, SYSUTCDATETIME())
    WHEN NOT MATCHED BY SOURCE THEN
        UPDATE SET is_active = 0, updated_at = SYSUTCDATETIME();
    COMMIT;

    -- old truncate-and-reload, replaced 2024-03 because the app lost rows during the load window
    -- TRUNCATE TABLE rpt.CustomerSummary;
    -- INSERT INTO rpt.CustomerSummary SELECT * FROM dbo.IQ_CustomerSummary;
END
GO
