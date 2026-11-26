-- Collections workload by priority and segment (Impala).
-- impala-shell --var=run_date=2024-03-31 -f sql/marts/q_collections_priority_impala.sql

SELECT /* +STRAIGHT_JOIN */
       w.priority,
       c.segment,
       COUNT(*)                     AS accounts,
       NDV(w.customer_sk)           AS approx_customers,
       SUM(w.balance)               AS balance_at_risk,
       APPX_MEDIAN(w.days_past_due) AS median_dpd,
       MAX(w.risk_score)            AS max_risk_score
FROM synth_mart.collections_watchlist w
JOIN [SHUFFLE] synth_mart.customer_360 c
  ON w.customer_sk = c.customer_sk
WHERE w.snapshot_date = '${var:run_date}'
GROUP BY w.priority, c.segment
ORDER BY CASE w.priority WHEN 'HIGH' THEN 1 WHEN 'MEDIUM' THEN 2 ELSE 3 END, accounts DESC;
