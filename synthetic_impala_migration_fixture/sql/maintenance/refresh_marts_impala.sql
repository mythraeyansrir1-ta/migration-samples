-- Make Spark/Hive writes visible to Impala.
-- REFRESH picks up new files in existing tables; INVALIDATE METADATA is needed
-- for customer_360 because the CTAS fallback recreates the table.
-- impala-shell --var=run_date=2024-03-31 -f sql/maintenance/refresh_marts_impala.sql

REFRESH synth_mart.agg_daily_txn_summary PARTITION (txn_date='${var:run_date}');
REFRESH synth_mart.risk_portfolio_summary PARTITION (snapshot_date='${var:run_date}');
REFRESH synth_mart.collections_watchlist PARTITION (snapshot_date='${var:run_date}');
REFRESH synth_mart.merchant_rankings;
REFRESH synth_mart.application_funnel;
REFRESH synth_mart.agg_monthly_product_perf;
REFRESH synth_core.snap_account_daily;
REFRESH synth_features.model_scores;
INVALIDATE METADATA synth_mart.customer_360;
