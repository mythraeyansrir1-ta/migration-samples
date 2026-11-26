-- View synth_mart.vw_executive_kpis
-- Synthetic fixture DDL for Impala-facing mart tables. All names are fictional.
-- Run with: impala-shell -i ${IMPALA_HOST} -k --ssl -f sql/views/mart_vw_executive_kpis_impala.sql

-- Impala view: executive KPIs by day.
CREATE VIEW IF NOT EXISTS synth_mart.vw_executive_kpis AS
SELECT d.txn_date,
       SUM(d.txn_count)       AS txn_count,
       SUM(d.amount_base_sum) AS amount_base_sum,
       MAX(r.exposure)        AS exposure,
       MAX(r.dpd30_plus_count) AS dpd30_plus_count
FROM synth_mart.agg_daily_txn_summary d
LEFT JOIN (
    SELECT snapshot_date,
           SUM(exposure)         AS exposure,
           SUM(dpd30_plus_count) AS dpd30_plus_count
    FROM synth_mart.risk_portfolio_summary
    GROUP BY snapshot_date
) r ON d.txn_date = r.snapshot_date
GROUP BY d.txn_date;
