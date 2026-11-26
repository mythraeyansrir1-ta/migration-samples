-- Portfolio exposure share by score band for one snapshot (Impala).
-- impala-shell --var=run_date=2024-03-31 -f sql/marts/q_portfolio_exposure_by_band_impala.sql

SELECT r.product_family,
       r.score_band,
       r.account_count,
       r.exposure,
       ROUND(r.exposure / SUM(r.exposure) OVER (PARTITION BY r.product_family), 4) AS exposure_share,
       ROUND(r.dpd30_plus_count / CAST(r.account_count AS DOUBLE), 4)              AS dpd30_rate,
       r.avg_utilization
FROM synth_mart.risk_portfolio_summary r
WHERE r.snapshot_date = '${var:run_date}'
ORDER BY r.product_family, r.score_band;
