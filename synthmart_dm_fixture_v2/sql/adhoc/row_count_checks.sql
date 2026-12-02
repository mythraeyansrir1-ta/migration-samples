-- Ad hoc row count checks (Hive or Impala). Replace the literal dates as needed.

-- rows per partition for the daily marts, last 10 business dates
SELECT business_date, count(*) AS row_cnt
FROM SYNTH_MART.mart_insights_feed
GROUP BY business_date
ORDER BY business_date DESC
LIMIT 10;

SELECT business_date, count(*) AS row_cnt
FROM SYNTH_MART.mart_deposit_trends
GROUP BY business_date
ORDER BY business_date DESC
LIMIT 10;

-- NBS: customers and recommendations per run
SELECT run_date, count(DISTINCT cust_id) AS cust_cnt, count(*) AS rec_cnt
FROM SYNTH_MART.mart_nbs_recommendations
GROUP BY run_date
ORDER BY run_date DESC;

-- compare with the counts recorded by reconciliation
SELECT a.table_nm, a.business_date, a.row_cnt, a.check_ts
FROM SYNTH_AUDIT.aud_row_counts a
WHERE a.business_date >= '2025-07-01'
ORDER BY a.table_nm, a.business_date;

-- job runs that failed this month
SELECT job_nm, run_id, start_ts, end_ts, status_cd
FROM SYNTH_AUDIT.aud_job_runs
WHERE status_cd = 'F' AND business_date >= '2025-07-01'
ORDER BY start_ts DESC;
