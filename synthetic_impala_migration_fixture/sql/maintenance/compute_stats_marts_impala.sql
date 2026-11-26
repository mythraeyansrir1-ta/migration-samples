-- Refresh Impala planner statistics for the marts after the nightly build.
-- impala-shell --var=run_date=2024-03-31 --var=month_key=2024-03 -f sql/maintenance/compute_stats_marts_impala.sql

COMPUTE INCREMENTAL STATS synth_mart.agg_daily_txn_summary PARTITION (txn_date='${var:run_date}');
COMPUTE INCREMENTAL STATS synth_mart.risk_portfolio_summary PARTITION (snapshot_date='${var:run_date}');
COMPUTE INCREMENTAL STATS synth_mart.collections_watchlist PARTITION (snapshot_date='${var:run_date}');
COMPUTE INCREMENTAL STATS synth_mart.merchant_rankings PARTITION (month_key='${var:month_key}');
COMPUTE INCREMENTAL STATS synth_mart.application_funnel PARTITION (application_month='${var:month_key}');
COMPUTE STATS synth_mart.customer_360;
COMPUTE STATS synth_core.dim_product;
COMPUTE STATS synth_core.dim_merchant;

SHOW TABLE STATS synth_mart.agg_daily_txn_summary;
SHOW COLUMN STATS synth_mart.customer_360;
