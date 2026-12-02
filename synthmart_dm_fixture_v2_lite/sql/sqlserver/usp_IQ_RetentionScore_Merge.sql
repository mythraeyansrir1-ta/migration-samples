-- SynthIQ: merge staged retention scores
CREATE OR ALTER PROCEDURE dbo.usp_IQ_RetentionScore_Merge @business_date DATE
AS
BEGIN
    MERGE rpt.RetentionScore AS t
    USING (SELECT cust_key, prob1, risk_flag FROM dbo.IQ_RetentionScore_Stage
           WHERE business_date = @business_date) AS s
    ON t.cust_key = s.cust_key
    WHEN MATCHED THEN UPDATE SET t.prob1 = s.prob1, t.risk_flag = s.risk_flag, t.business_date = @business_date
    WHEN NOT MATCHED THEN INSERT (cust_key, prob1, risk_flag, business_date)
         VALUES (s.cust_key, s.prob1, s.risk_flag, @business_date);
END
GO
