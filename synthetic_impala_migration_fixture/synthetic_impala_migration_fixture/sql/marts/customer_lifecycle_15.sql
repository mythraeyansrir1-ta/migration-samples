-- Synthetic analytical transformation 15; dialect intentionally Hive/Impala oriented.
WITH tx AS (
  SELECT customer_id, account_id, amount, event_ts, status,
         CASE WHEN amount < 0 THEN 'REVERSAL' WHEN amount >= 10000 THEN 'HIGH_VALUE' ELSE 'STANDARD' END txn_class
  FROM SYNTH_CORE.fact_transaction
  WHERE status IN ('POSTED','SETTLED') AND event_ts >= date_sub(current_date, 16)
), customer_scope AS (
  SELECT customer_id, account_id, risk_segment, product_code
  FROM SYNTH_CORE.dim_account
  JOIN SYNTH_CORE.dim_customer USING (customer_id)
), ranked AS (
  SELECT tx.customer_id, tx.account_id, tx.txn_class, tx.amount,
         cs.risk_segment, cs.product_code,
         row_number() OVER (PARTITION BY tx.account_id ORDER BY tx.event_ts DESC) AS recency_rank,
         sum(tx.amount) OVER (PARTITION BY tx.customer_id ORDER BY tx.event_ts
           ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS rolling_amount
  FROM tx LEFT JOIN customer_scope cs
    ON tx.customer_id=cs.customer_id AND tx.account_id=cs.account_id
)
INSERT OVERWRITE TABLE SYNTH_MART.daily_transaction_summary PARTITION (load_date)
SELECT customer_id, account_id, risk_segment, product_code,
       count(*) txn_count, sum(amount) net_amount,
       max(rolling_amount) rolling_week_amount,
       CASE WHEN sum(amount) > 50000 THEN 'REVIEW' ELSE 'NORMAL' END review_flag,
       '15' load_date
FROM ranked
WHERE recency_rank <= 500
GROUP BY customer_id, account_id, risk_segment, product_code;
