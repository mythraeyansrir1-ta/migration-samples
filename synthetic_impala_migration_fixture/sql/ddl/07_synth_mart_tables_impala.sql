-- SYNTH_MART Impala-facing tables
-- Synthetic fixture DDL for Impala-facing mart tables. All names are fictional.
-- Run with: impala-shell -i ${IMPALA_HOST} -k --ssl -f sql/ddl/07_synth_mart_tables_impala.sql

-- Daily transaction aggregate for dashboards.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.agg_daily_txn_summary (
    channel STRING,
    txn_type STRING,
    product_family STRING,
    txn_count BIGINT,
    amount_base_sum DECIMAL(22,2),
    distinct_customers BIGINT
)
COMMENT 'Daily transaction aggregate for dashboards.'
PARTITIONED BY (txn_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/agg_daily_txn_summary';

-- Monthly product performance.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.agg_monthly_product_perf (
    product_sk BIGINT,
    product_name STRING,
    active_accounts BIGINT,
    new_accounts BIGINT,
    total_balance DECIMAL(22,2),
    revenue_estimate DECIMAL(22,2)
)
COMMENT 'Monthly product performance.'
PARTITIONED BY (month_key STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/agg_monthly_product_perf';

-- One row per customer, rebuilt nightly.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.customer_360 (
    customer_sk BIGINT,
    customer_id STRING,
    segment STRING,
    region STRING,
    active_accounts INT,
    total_balance DECIMAL(18,2),
    txn_count_30d INT,
    latest_risk_score DOUBLE,
    risk_band STRING,
    last_interaction_ts TIMESTAMP,
    products_held ARRAY<STRING>
)
COMMENT 'One row per customer, rebuilt nightly.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/customer_360';

-- Portfolio exposure by product family and score band.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.risk_portfolio_summary (
    product_family STRING,
    score_band STRING,
    account_count BIGINT,
    exposure DECIMAL(22,2),
    avg_utilization DOUBLE,
    dpd30_plus_count BIGINT
)
COMMENT 'Portfolio exposure by product family and score band.'
PARTITIONED BY (snapshot_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/risk_portfolio_summary';

-- Monthly application funnel.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.application_funnel (
    channel STRING,
    product_family STRING,
    submitted BIGINT,
    approved BIGINT,
    declined BIGINT,
    approval_rate DOUBLE,
    median_decision_hours DOUBLE
)
COMMENT 'Monthly application funnel.'
PARTITIONED BY (application_month STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/application_funnel';

-- Monthly merchant ranking within category group.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.merchant_rankings (
    merchant_sk BIGINT,
    merchant_name STRING,
    category_group STRING,
    txn_count BIGINT,
    amount_base_sum DECIMAL(22,2),
    rank_in_category INT
)
COMMENT 'Monthly merchant ranking within category group.'
PARTITIONED BY (month_key STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/merchant_rankings';

-- Daily delinquent-account watchlist.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.collections_watchlist (
    account_sk BIGINT,
    customer_sk BIGINT,
    days_past_due INT,
    balance DECIMAL(18,2),
    risk_score DOUBLE,
    priority STRING
)
COMMENT 'Daily delinquent-account watchlist.'
PARTITIONED BY (snapshot_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/collections_watchlist';

-- Make the new tables visible to all Impala coordinators.

INVALIDATE METADATA synth_mart.agg_daily_txn_summary;
INVALIDATE METADATA synth_mart.agg_monthly_product_perf;
INVALIDATE METADATA synth_mart.customer_360;
INVALIDATE METADATA synth_mart.risk_portfolio_summary;
INVALIDATE METADATA synth_mart.application_funnel;
INVALIDATE METADATA synth_mart.merchant_rankings;
INVALIDATE METADATA synth_mart.collections_watchlist;
