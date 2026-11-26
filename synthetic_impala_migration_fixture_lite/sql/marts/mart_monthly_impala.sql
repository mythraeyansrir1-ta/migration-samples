-- Month-end Impala marts. Launched by src/minimart/analytics/marts.py and dags/wf_monthly.xml.
-- Run: impala-shell -i ${IMPALA_HOST} -k --ssl --var=month_id=2024-06 --var=run_dt=2024-06-30 \
--        -f sql/marts/mart_monthly_impala.sql

SET MEM_LIMIT=8g;

-- 1. Product book for the month (static partition).
INSERT OVERWRITE synth_mart.m_monthly_product PARTITION (month_id='${var:month_id}')
SELECT p.product_key,
       p.product_name,
       COUNT(DISTINCT s.acct_key)                                         AS open_accts,
       COUNT(DISTINCT CASE WHEN SUBSTR(CAST(a.opened_on AS STRING), 1, 7) = '${var:month_id}'
                           THEN a.acct_key END)                           AS new_accts,
       CAST(SUM(s.balance_amt) AS DECIMAL(22,2))                          AS balance_total
FROM synth_core.s_account_daily s
JOIN [BROADCAST] synth_core.d_product p ON s.product_key = p.product_key
JOIN synth_core.d_account a ON s.acct_key = a.acct_key AND a.is_current = true
WHERE s.snap_dt = '${var:run_dt}'
  AND s.acct_status <> 'CLOSED'
GROUP BY p.product_key, p.product_name;

-- 2. Application funnel (dynamic partition on month_id).
INSERT OVERWRITE synth_mart.m_app_funnel PARTITION (month_id)
SELECT f.channel,
       p.family,
       COUNT(*)                                              AS submitted,
       SUM(CASE WHEN f.outcome = 'APPROVED' THEN 1 ELSE 0 END) AS approved,
       SUM(CASE WHEN f.outcome = 'DECLINED' THEN 1 ELSE 0 END) AS declined,
       SUM(CASE WHEN f.outcome = 'APPROVED' THEN 1 ELSE 0 END) / COUNT(*) AS approval_rate,
       SUBSTR(f.app_dt, 1, 7)                                AS month_id
FROM synth_core.f_loan_app f
LEFT JOIN synth_core.d_product p ON f.product_key = p.product_key
WHERE SUBSTR(f.app_dt, 1, 7) = '${var:month_id}'
GROUP BY f.channel, p.family, SUBSTR(f.app_dt, 1, 7);

-- 3. Customer summary, rebuilt with CTAS (Impala cannot INSERT OVERWRITE a renamed table atomically).
DROP TABLE IF EXISTS synth_mart.m_customer_summary PURGE;

CREATE TABLE synth_mart.m_customer_summary STORED AS PARQUET AS
SELECT /* +STRAIGHT_JOIN */
       c.cust_key,
       c.cust_no,
       c.tier,
       prof.region,
       COUNT(DISTINCT s.acct_key)                       AS open_accts,
       CAST(SUM(s.balance_amt) AS DECIMAL(22,2))        AS balance_total,
       MAX(sc.pd_score)                                 AS latest_pd,
       MAX(sc.band)                                     AS band
FROM synth_core.d_customer c
JOIN [SHUFFLE] synth_core.s_account_daily s
  ON s.cust_key = c.cust_key AND s.snap_dt = '${var:run_dt}'
LEFT JOIN (
    SELECT st.cust_no, st.addr.region AS region,
           ROW_NUMBER() OVER (PARTITION BY st.cust_no ORDER BY st.load_dt DESC) AS rn
    FROM synth_stage.cust_profile_stg st
) prof ON prof.cust_no = c.cust_no AND prof.rn = 1
LEFT JOIN (
    SELECT o.cust_key, o.pd_score, o.band,
           ROW_NUMBER() OVER (PARTITION BY o.cust_key ORDER BY o.score_dt DESC) AS rn
    FROM synth_features.score_output o
    WHERE o.model_id = 'pd_logit'
) sc ON sc.cust_key = c.cust_key AND sc.rn = 1
WHERE c.is_current = true
GROUP BY c.cust_key, c.cust_no, c.tier, prof.region;

COMPUTE STATS synth_mart.m_customer_summary;
COMPUTE INCREMENTAL STATS synth_mart.m_monthly_product PARTITION (month_id='${var:month_id}');
REFRESH synth_mart.m_app_funnel;
