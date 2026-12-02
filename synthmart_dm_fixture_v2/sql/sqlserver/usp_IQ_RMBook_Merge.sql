-- SQL Server (SynthIQ): merge the RM book staging table loaded by iq_pipelines.run_rm_book.
CREATE OR ALTER PROCEDURE dbo.usp_IQ_RMBook_Merge
    @business_date DATE = NULL
AS
BEGIN
    SET NOCOUNT ON;
    IF @business_date IS NULL
        SELECT @business_date = MAX(CAST(business_date AS DATE)) FROM dbo.IQ_RMBook;

    DELETE b
    FROM rpt.RMBook b
    WHERE b.business_date = @business_date;

    INSERT INTO rpt.RMBook (CBM, cust_id, rm_role_cd, book_bal, book_rev, book_rank, business_date)
    SELECT s.CBM, s.cust_id, s.rm_role_cd, s.book_bal, s.book_rev,
           DENSE_RANK() OVER (PARTITION BY s.CBM ORDER BY s.book_rev DESC, s.book_bal DESC) AS book_rank,
           @business_date
    FROM dbo.IQ_RMBook s
    WHERE s.rm_role_cd <> 'X'          -- X = expired assignment, filtered upstream too
      AND s.CBM IS NOT NULL;

    -- keep 13 month-ends for the trend screen
    DELETE FROM rpt.RMBook
    WHERE business_date < DATEADD(MONTH, -13, @business_date)
      AND business_date <> EOMONTH(business_date);
END
GO
