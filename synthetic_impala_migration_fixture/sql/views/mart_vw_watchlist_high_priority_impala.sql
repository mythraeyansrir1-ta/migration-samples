-- View synth_mart.vw_watchlist_high_priority
-- Synthetic fixture DDL for Impala-facing mart tables. All names are fictional.
-- Run with: impala-shell -i ${IMPALA_HOST} -k --ssl -f sql/views/mart_vw_watchlist_high_priority_impala.sql

-- Impala view: high priority collections accounts.
CREATE VIEW IF NOT EXISTS synth_mart.vw_watchlist_high_priority AS
SELECT /* +STRAIGHT_JOIN */
       w.snapshot_date,
       w.account_sk,
       c.customer_id,
       c.segment,
       w.days_past_due,
       w.balance,
       w.risk_score
FROM synth_mart.collections_watchlist w
JOIN [SHUFFLE] synth_mart.customer_360 c
  ON w.customer_sk = c.customer_sk
WHERE w.priority = 'HIGH';
