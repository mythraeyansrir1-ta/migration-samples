-- DDL for SYNTH_FEATURES. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/04_create_synth_features.hql -hivevar env=dev

CREATE DATABASE IF NOT EXISTS SYNTH_FEATURES LOCATION '/warehouse/tablespace/external/hive/synth_features.db';

-- Credit features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_credit_monthly (
    cust_id STRING,
    bureau_score SMALLINT,
    utilization_pct FLOAT,
    dpd_max SMALLINT,
    loan_bal DECIMAL(18,2),
    card_bal DECIMAL(18,2),
    credit_limit DECIMAL(18,2)
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_credit_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Deposit features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_deposit_monthly (
    cust_id STRING,
    dda_avg_bal DECIMAL(18,2),
    sav_avg_bal DECIMAL(18,2),
    cd_avg_bal DECIMAL(18,2),
    bal_trend_3m DOUBLE,
    deposit_cnt INT,
    withdrawal_cnt INT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_deposit_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Revenue features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_revenue_monthly (
    cust_id STRING,
    nii_3m DECIMAL(18,2),
    fee_3m DECIMAL(18,2),
    total_rev_12m DECIMAL(18,2),
    rev_rank INT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_revenue_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Customer 360 wide feature set
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_customer_360 (
    cust_id STRING,
    segment_cd STRING,
    age_yrs SMALLINT,
    tenure_months INT,
    product_cnt SMALLINT,
    total_bal DECIMAL(18,2),
    total_rev_12m DECIMAL(18,2),
    digital_flag TINYINT,
    region_cd STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_customer_360'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Commercial channel features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_channel_commercial (
    cust_id STRING,
    branch_visits INT,
    online_sessions INT,
    rm_contacts INT,
    wire_cnt INT,
    ach_cnt INT,
    pref_channel STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_channel_commercial'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Consumer channel features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_channel_consumer (
    cust_id STRING,
    mobile_sessions INT,
    web_sessions INT,
    atm_txn_cnt INT,
    branch_txn_cnt INT,
    call_cnt INT,
    pref_channel STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_channel_consumer'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Period-over-period deltas
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_delta_features (
    cust_id STRING,
    feature_nm STRING,
    curr_val DOUBLE,
    prior_val DOUBLE,
    delta_abs DOUBLE,
    delta_pct DOUBLE
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_delta_features'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Attrition model input
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_model_input (
    cust_id STRING,
    segment_cd STRING,
    total_bal DECIMAL(18,2),
    product_cnt SMALLINT,
    bureau_score SMALLINT,
    utilization_pct FLOAT,
    bal_trend_3m DOUBLE,
    total_rev_12m DECIMAL(18,2),
    digital_flag TINYINT,
    attrition_flag TINYINT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_model_input'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Transaction behaviour features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_txn_behavior (
    cust_id STRING,
    avg_txn_amt DOUBLE,
    txn_cnt_3m INT,
    max_txn_amt DECIMAL(18,2),
    merchant_div_idx FLOAT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_txn_behavior'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Digital engagement features
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_FEATURES.ftr_digital_engagement (
    cust_id STRING,
    login_days INT,
    mobile_share FLOAT,
    last_login_dt DATE,
    engagement_band STRING
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_features.db/ftr_digital_engagement'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

