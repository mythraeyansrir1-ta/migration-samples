-- DDL for SYNTH_MART. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/05_create_synth_mart.hql -hivevar env=dev

CREATE DATABASE IF NOT EXISTS SYNTH_MART LOCATION '/warehouse/tablespace/external/hive/synth_mart.db';

-- Customer summary for SQL Server IQ app
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_customer_summary (
    cust_id STRING,
    a_user_id STRING,
    segment_cd STRING,
    total_bal DECIMAL(18,2),
    total_rev_12m DECIMAL(18,2),
    product_cnt SMALLINT,
    attrition_score DOUBLE
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_customer_summary'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- RM portfolio snapshot
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_portfolio_snapshot (
    a_user_id STRING,
    region_cd STRING,
    cust_cnt INT,
    total_bal DECIMAL(20,2),
    total_rev DECIMAL(20,2)
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_portfolio_snapshot'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Attrition model scores
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_attrition_scores (
    cust_id STRING,
    model_nm STRING,
    score DOUBLE,
    score_decile TINYINT,
    score_band STRING,
    model_version STRING
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_attrition_scores'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Next best solution recommendations
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_nbs_recommendations (
    cust_id STRING,
    a_user_id STRING,
    rec_rank TINYINT,
    product_family STRING,
    propensity DOUBLE,
    reason_cd STRING
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_nbs_recommendations'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Commercial channel preference
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_channel_pref_commercial (
    cust_id STRING,
    a_user_id STRING,
    pref_channel STRING,
    pref_prob DOUBLE
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_channel_pref_commercial'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Consumer channel preference
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_channel_pref_consumer (
    cust_id STRING,
    pref_channel STRING,
    pref_prob DOUBLE,
    second_channel STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_channel_pref_consumer'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- RM insight feed
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_insights_feed (
    cust_id STRING,
    a_user_id STRING,
    insight_type STRING,
    insight_txt STRING,
    priority SMALLINT,
    created_dt DATE
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_insights_feed'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- RM book of business
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_rm_book (
    a_user_id STRING,
    cust_id STRING,
    rm_role_cd STRING,
    book_bal DECIMAL(18,2),
    book_rev DECIMAL(18,2)
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_rm_book'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Product penetration by region
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_product_penetration (
    region_cd STRING,
    product_family STRING,
    penetration_pct FLOAT,
    cust_cnt INT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_product_penetration'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Deposit trend flags
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_deposit_trends (
    cust_id STRING,
    a_user_id STRING,
    bal_change_30d DECIMAL(18,2),
    bal_change_90d DECIMAL(18,2),
    trend_flag STRING
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_deposit_trends'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Credit exposure
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_credit_exposure (
    cust_id STRING,
    a_user_id STRING,
    total_exposure DECIMAL(20,2),
    utilization_pct FLOAT,
    risk_band STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_credit_exposure'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Revenue attribution
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_revenue_attribution (
    cust_id STRING,
    product_family STRING,
    rev_amt DECIMAL(18,2),
    attribution_pct FLOAT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_revenue_attribution'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- SHAP reason codes
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_shap_explanations (
    cust_id STRING,
    model_nm STRING,
    feature_nm STRING,
    shap_value DOUBLE,
    feature_rank TINYINT
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_shap_explanations'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Greenprint planning extract
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_greenprint_extract (
    cust_id STRING,
    a_user_id STRING,
    blueprint_section STRING,
    metric_nm STRING,
    metric_val DOUBLE
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_greenprint_extract'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Score history (all models)
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_MART.mart_score_history (
    cust_id STRING,
    model_nm STRING,
    score DOUBLE
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/mart_score_history'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

