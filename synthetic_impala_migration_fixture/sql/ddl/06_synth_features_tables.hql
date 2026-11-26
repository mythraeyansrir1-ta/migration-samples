-- SYNTH_FEATURES feature tables and scores
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/06_synth_features_tables.hql

-- Rolling transaction velocity features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_txn_velocity (
    customer_sk BIGINT,
    txn_count_1d INT,
    txn_count_7d INT,
    txn_count_30d INT,
    amount_sum_7d DECIMAL(18,2),
    amount_sum_30d DECIMAL(18,2),
    distinct_merchants_30d INT,
    max_txn_amount_30d DECIMAL(18,2)
)
COMMENT 'Rolling transaction velocity features.'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_txn_velocity';

-- Balance and utilization trend features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_balance_trend (
    customer_sk BIGINT,
    avg_utilization_30d DOUBLE,
    utilization_slope_90d DOUBLE,
    max_dpd_90d INT,
    balance_change_30d DECIMAL(18,2)
)
COMMENT 'Balance and utilization trend features.'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_balance_trend';

-- Interaction-derived behavioural signals.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_interaction_signals (
    customer_sk BIGINT,
    interactions_30d INT,
    complaints_90d INT,
    avg_sentiment_30d DOUBLE,
    top_channel STRING,
    recent_tags ARRAY<STRING>
)
COMMENT 'Interaction-derived behavioural signals.'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_interaction_signals';

-- Application history features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_application_profile (
    customer_sk BIGINT,
    applications_180d INT,
    declines_180d INT,
    avg_requested_amount DOUBLE,
    last_application_channel STRING
)
COMMENT 'Application history features.'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_application_profile';

-- Customer risk features including a sparse feature map.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_customer_risk (
    customer_sk BIGINT,
    bureau_score INT,
    score_band STRING,
    risk_flags ARRAY<STRING>,
    feature_vector MAP<STRING,DOUBLE>,
    tenure_months INT
)
COMMENT 'Customer risk features including a sparse feature map.'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_customer_risk';

-- Wide model-ready feature table (one row per customer per feature_date).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.feat_store_wide (
    customer_sk BIGINT,
    txn_count_30d INT,
    amount_sum_30d DECIMAL(18,2),
    avg_utilization_30d DOUBLE,
    max_dpd_90d INT,
    interactions_30d INT,
    complaints_90d INT,
    applications_180d INT,
    bureau_score INT,
    tenure_months INT
)
COMMENT 'Wide model-ready feature table (one row per customer per feature_date).'
PARTITIONED BY (feature_date STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/feat_store_wide';

-- Batch model scores.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.model_scores (
    customer_sk BIGINT,
    model_version STRING,
    score DOUBLE,
    score_band STRING,
    scored_ts TIMESTAMP,
    assignment_group STRING
)
COMMENT 'Batch model scores.'
PARTITIONED BY (score_date STRING, model_name STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/model_scores';
