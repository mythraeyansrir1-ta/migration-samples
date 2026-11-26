-- Day-over-day and 7-day moving average transaction trend (Impala analytic functions).
-- impala-shell --var=start_date=2024-03-01 --var=end_date=2024-03-31 -f sql/marts/q_daily_txn_trend_impala.sql

WITH daily AS (
    SELECT txn_date,
           SUM(txn_count)       AS txn_count,
           SUM(amount_base_sum) AS amount_base_sum
    FROM synth_mart.agg_daily_txn_summary
    WHERE txn_date BETWEEN '${var:start_date}' AND '${var:end_date}'
    GROUP BY txn_date
)
SELECT txn_date,
       txn_count,
       amount_base_sum,
       txn_count - LAG(txn_count, 1) OVER (ORDER BY txn_date)                          AS txn_count_dod,
       AVG(amount_base_sum) OVER (ORDER BY txn_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS amount_ma7
FROM daily
ORDER BY txn_date;
