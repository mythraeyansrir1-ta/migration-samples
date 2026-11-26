-- Monthly product performance, built in Impala from the month-end snapshot.
-- Run: impala-shell -i ${IMPALA_HOST} -k --ssl --var=month_key=2024-03 --var=month_start=2024-03-01
--      --var=month_end=2024-03-31 -f sql/marts/mart_agg_monthly_product_perf_impala.sql
-- Called by src/synthmart/analytics/product_performance.py and dags/wf_marts_impala.xml.

REFRESH synth_core.snap_account_daily PARTITION (snapshot_date='${var:month_end}');

INSERT OVERWRITE synth_mart.agg_monthly_product_perf PARTITION (month_key='${var:month_key}')
SELECT /* +STRAIGHT_JOIN */
       p.product_sk,
       p.product_name,
       COUNT(DISTINCT CASE WHEN s.status = 'ACTIVE' THEN s.account_sk END)              AS active_accounts,
       COUNT(DISTINCT CASE WHEN a.open_date BETWEEN CAST('${var:month_start}' AS TIMESTAMP)
                                                AND CAST('${var:month_end}' AS TIMESTAMP)
                           THEN s.account_sk END)                                        AS new_accounts,
       CAST(SUM(s.balance) AS DECIMAL(22,2))                                             AS total_balance,
       CAST(SUM(s.balance * p.interest_rate / 12) + SUM(p.annual_fee) / 12 AS DECIMAL(22,2)) AS revenue_estimate
FROM synth_core.snap_account_daily s
JOIN [BROADCAST] synth_core.dim_product p
  ON s.product_sk = p.product_sk
JOIN [SHUFFLE] synth_core.dim_account a
  ON s.account_sk = a.account_sk
 AND a.is_current = true
WHERE s.snapshot_date = '${var:month_end}'
GROUP BY p.product_sk, p.product_name;

COMPUTE INCREMENTAL STATS synth_mart.agg_monthly_product_perf PARTITION (month_key='${var:month_key}');
