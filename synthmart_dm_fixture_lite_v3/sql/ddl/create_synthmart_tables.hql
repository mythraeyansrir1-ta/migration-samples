-- SynthMart DDL (all layers). Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/create_synthmart_tables.hql -hivevar env=dev

CREATE DATABASE IF NOT EXISTS SYNTH_RAW LOCATION '/data/landing/synth_raw';

-- Daily customer master extract
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_customer_master (
    cust_id STRING,
    first_nm STRING,
    last_nm STRING,
    birth_dt DATE,
    segment_cd STRING,
    branch_id STRING,
    open_dt DATE,
    status_cd STRING,
    zip5 STRING
)
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_customer_master';

-- Daily account master extract
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_account_master (
    acct_id STRING,
    cust_id STRING,
    product_cd STRING,
    open_dt DATE,
    close_dt DATE,
    acct_status STRING,
    branch_id STRING,
    currency_cd STRING
)
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_account_master';

-- Deposit transactions
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_deposit_txn (
    txn_id STRING,
    acct_id STRING,
    txn_ts TIMESTAMP,
    txn_amt DECIMAL(18,2),
    txn_type_cd STRING,
    channel_cd STRING,
    merchant_cat STRING
)
PARTITIONED BY (load_date STRING)
STORED AS AVRO
LOCATION '/data/landing/synth_raw/raw_deposit_txn';

-- Loan transactions
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_loan_txn (
    txn_id STRING,
    acct_id STRING,
    txn_ts TIMESTAMP,
    principal_amt DECIMAL(18,2),
    interest_amt DECIMAL(18,2),
    txn_type_cd STRING
)
PARTITIONED BY (load_date STRING)
STORED AS AVRO
LOCATION '/data/landing/synth_raw/raw_loan_txn';

-- Card transactions
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_card_txn (
    txn_id STRING,
    acct_id STRING,
    txn_ts TIMESTAMP,
    txn_amt DECIMAL(18,2),
    mcc_cd STRING,
    channel_cd STRING
)
PARTITIONED BY (load_date STRING)
STORED AS AVRO
LOCATION '/data/landing/synth_raw/raw_card_txn';

-- Branch reference
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_branch_ref (
    branch_id STRING,
    branch_nm STRING,
    region_cd STRING,
    market_cd STRING,
    open_dt DATE,
    sq_ft INT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_branch_ref';

-- Product reference
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_product_ref (
    product_cd STRING,
    product_nm STRING,
    product_family STRING,
    line_of_business STRING,
    is_active TINYINT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_product_ref';

-- Digital and branch channel events
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_channel_events (
    event_id STRING,
    cust_id STRING,
    event_ts TIMESTAMP,
    channel_cd STRING,
    event_type STRING,
    device_type STRING,
    session_id STRING
)
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_channel_events';

-- Relationship manager assignment
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_rm_assignment (
    a_user_id STRING,
    cust_id STRING,
    rm_role_cd STRING,
    assign_start_dt DATE,
    assign_end_dt DATE
)
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_rm_assignment';

-- Monthly bureau attributes
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_credit_bureau (
    cust_id STRING,
    bureau_score SMALLINT,
    score_dt DATE,
    delinquency_cnt TINYINT,
    utilization_pct FLOAT,
    inquiries_6m TINYINT
)
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/landing/synth_raw/raw_credit_bureau'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Business calendar
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_business_calendar (
    cal_date DATE,
    is_business_day TINYINT,
    fiscal_month STRING,
    fiscal_qtr STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = '|', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/synth_raw/raw_business_calendar';


CREATE DATABASE IF NOT EXISTS SYNTH_STAGE LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db';

-- Cleansed customer
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_customer (
    cust_id STRING,
    full_nm STRING,
    age_yrs SMALLINT,
    segment_cd STRING,
    branch_id STRING,
    tenure_months INT,
    status_cd STRING,
    zip5 STRING
)
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_customer'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Cleansed account with product family
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_account (
    acct_id STRING,
    cust_id STRING,
    product_cd STRING,
    product_family STRING,
    open_dt DATE,
    close_dt DATE,
    is_open TINYINT,
    branch_id STRING
)
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_account'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Account end-of-day balance
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_daily_balance (
    acct_id STRING,
    cust_id STRING,
    ledger_bal DECIMAL(18,2),
    avail_bal DECIMAL(18,2),
    product_family STRING
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_daily_balance'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Unified transactions (deposit, loan, card)
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_txn_enriched (
    txn_id STRING,
    acct_id STRING,
    cust_id STRING,
    txn_ts TIMESTAMP,
    txn_amt DECIMAL(18,2),
    txn_type_cd STRING,
    channel_cd STRING,
    source_sys STRING
)
PARTITIONED BY (txn_month STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_txn_enriched'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Loan positions
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_loan_position (
    acct_id STRING,
    cust_id STRING,
    principal_bal DECIMAL(18,2),
    rate_pct FLOAT,
    days_past_due SMALLINT
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_loan_position'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Card positions
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_card_position (
    acct_id STRING,
    cust_id STRING,
    card_bal DECIMAL(18,2),
    credit_limit DECIMAL(18,2),
    utilization_pct FLOAT
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_card_position'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Channel events, deduplicated
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_channel_events (
    event_id STRING,
    cust_id STRING,
    event_ts TIMESTAMP,
    channel_cd STRING,
    event_type STRING,
    device_type STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_channel_events'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Product holdings snapshot
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_product_holdings (
    cust_id STRING,
    product_family STRING,
    product_cd STRING,
    acct_cnt INT,
    first_open_dt DATE
)
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_product_holdings'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- RM portfolio snapshot
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_rm_portfolio (
    a_user_id STRING,
    cust_id STRING,
    rm_role_cd STRING,
    is_primary TINYINT
)
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_rm_portfolio'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Business calendar with prior business date
CREATE TABLE IF NOT EXISTS SYNTH_STAGE.stg_business_calendar (
    cal_date DATE,
    is_business_day TINYINT,
    prior_business_date DATE,
    fiscal_month STRING
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/stg_business_calendar'
TBLPROPERTIES ('parquet.compression'='SNAPPY');


CREATE DATABASE IF NOT EXISTS SYNTH_CORE LOCATION '/warehouse/tablespace/external/hive/synth_core.db';

-- Customer dimension (SCD1)
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_customer_dim (
    cust_id STRING,
    full_nm STRING,
    segment_cd STRING,
    branch_id STRING,
    region_cd STRING,
    age_yrs SMALLINT,
    tenure_months INT,
    household_id STRING,
    is_active TINYINT
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_customer_dim'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Account dimension
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_account_dim (
    acct_id STRING,
    cust_id STRING,
    product_cd STRING,
    product_family STRING,
    line_of_business STRING,
    open_dt DATE,
    close_dt DATE,
    is_open TINYINT
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_account_dim'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Daily balances with MTD average
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_daily_balances (
    cust_id STRING,
    acct_id STRING,
    product_family STRING,
    ledger_bal DECIMAL(18,2),
    avail_bal DECIMAL(18,2),
    avg_bal_mtd DECIMAL(18,2)
)
PARTITIONED BY (business_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_daily_balances'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Monthly balance rollup
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_monthly_balances (
    cust_id STRING,
    product_family STRING,
    month_end_dt DATE,
    avg_bal DECIMAL(18,2),
    end_bal DECIMAL(18,2),
    max_bal DECIMAL(18,2),
    min_bal DECIMAL(18,2)
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_monthly_balances'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Monthly transaction rollup
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_txn_monthly (
    cust_id STRING,
    channel_cd STRING,
    txn_cnt INT,
    txn_amt DECIMAL(18,2),
    debit_cnt INT,
    credit_cnt INT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_txn_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Monthly product holdings
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_product_holdings (
    cust_id STRING,
    product_family STRING,
    acct_cnt SMALLINT,
    holding_flag TINYINT,
    tenure_months INT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_product_holdings'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Household membership
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_household (
    household_id STRING,
    cust_id STRING,
    hh_role_cd STRING,
    hh_size TINYINT
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_household'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Branch dimension
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_branch_dim (
    branch_id STRING,
    branch_nm STRING,
    region_cd STRING,
    market_cd STRING
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_branch_dim'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Monthly revenue by product family
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_revenue_monthly (
    cust_id STRING,
    product_family STRING,
    nii_amt DECIMAL(18,2),
    fee_amt DECIMAL(18,2),
    total_rev DECIMAL(18,2)
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_revenue_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Monthly channel usage
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_CORE.core_channel_usage_monthly (
    cust_id STRING,
    channel_cd STRING,
    session_cnt INT,
    txn_cnt INT,
    last_event_ts TIMESTAMP
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_core.db/core_channel_usage_monthly'
TBLPROPERTIES ('parquet.compression'='SNAPPY');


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


CREATE DATABASE IF NOT EXISTS SYNTH_AUDIT LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db';

-- Job run log
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_job_runs (
    job_nm STRING,
    run_id STRING,
    start_ts TIMESTAMP,
    end_ts TIMESTAMP,
    status_cd STRING,
    row_cnt BIGINT,
    business_date STRING
)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_job_runs'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- Model performance metrics
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_model_metrics (
    model_nm STRING,
    model_version STRING,
    metric_nm STRING,
    metric_val DOUBLE
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_model_metrics'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- PSI and CSI
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_psi_csi (
    model_nm STRING,
    feature_nm STRING,
    psi_val DOUBLE,
    csi_val DOUBLE,
    bin_cnt TINYINT
)
PARTITIONED BY (period STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_psi_csi'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- whylogs-style drift profiles
CREATE TABLE IF NOT EXISTS SYNTH_AUDIT.aud_drift_profiles (
    model_nm STRING,
    feature_nm STRING,
    profile_json STRING
)
PARTITIONED BY (run_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/aud_drift_profiles'
TBLPROPERTIES ('parquet.compression'='SNAPPY');

