-- SYNTH_CORE, SYNTH_FEATURES and SYNTH_AUDIT tables. Fictional fixture DDL.
-- Run: beeline -u "${BEELINE_URL}" -f sql/ddl/02_core_features_audit.hql

SET hive.support.concurrency=true;
SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager;

CREATE DATABASE IF NOT EXISTS synth_core COMMENT 'Dimensions, facts and snapshots';

CREATE DATABASE IF NOT EXISTS synth_features COMMENT 'Model features and scores';

CREATE DATABASE IF NOT EXISTS synth_audit COMMENT 'Run log, data quality and batch control';

-- Type-2 customer dimension.
CREATE TABLE IF NOT EXISTS synth_core.d_customer (
    cust_key BIGINT,
    cust_no STRING,
    display_name STRING,
    birth_yr INT,
    email_masked STRING,
    primary_phone STRING,
    addr STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>,
    tier STRING,
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN,
    row_hash STRING
)
COMMENT 'Type-2 customer dimension.'
CLUSTERED BY (cust_no) INTO 8 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/d_customer'
TBLPROPERTIES ('orc.compress' = 'ZLIB');

-- Type-2 account dimension.
CREATE TABLE IF NOT EXISTS synth_core.d_account (
    acct_key BIGINT,
    acct_no STRING,
    cust_no STRING,
    product_cd STRING,
    opened_on DATE,
    closed_on DATE,
    acct_status STRING,
    limit_amt DECIMAL(18,2),
    ccy STRING,
    valid_from DATE,
    valid_to DATE,
    is_current BOOLEAN
)
COMMENT 'Type-2 account dimension.'
CLUSTERED BY (acct_no) INTO 8 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/d_account'
TBLPROPERTIES ('orc.compress' = 'ZLIB');

-- Product dimension.
CREATE TABLE IF NOT EXISTS synth_core.d_product (
    product_key BIGINT,
    product_cd STRING,
    product_name STRING,
    family STRING,
    apr DECIMAL(9,4),
    fee DECIMAL(18,2),
    active_flag BOOLEAN
)
COMMENT 'Product dimension.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/d_product';

-- Merchant dimension.
CREATE TABLE IF NOT EXISTS synth_core.d_merchant (
    merchant_key BIGINT,
    merchant_cd STRING,
    merchant_name STRING,
    mcc STRING,
    mcc_group STRING,
    city STRING,
    region STRING
)
COMMENT 'Merchant dimension.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/d_merchant';

-- Calendar dimension.
CREATE TABLE IF NOT EXISTS synth_core.d_calendar (
    date_key INT,
    cal_date DATE,
    yr INT,
    qtr INT,
    mth INT,
    month_id STRING,
    dow INT,
    is_weekend BOOLEAN,
    is_month_end BOOLEAN
)
COMMENT 'Calendar dimension.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/d_calendar';

-- Transaction fact.
CREATE TABLE IF NOT EXISTS synth_core.f_txn (
    txn_ref STRING,
    acct_key BIGINT,
    cust_key BIGINT,
    merchant_key BIGINT,
    event_ts TIMESTAMP,
    amt_local DECIMAL(18,2),
    ccy STRING,
    amt_usd DECIMAL(18,2),
    channel STRING,
    txn_kind STRING,
    batch_no STRING
)
COMMENT 'Transaction fact.'
PARTITIONED BY (txn_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/f_txn';

-- Loan application fact.
CREATE TABLE IF NOT EXISTS synth_core.f_loan_app (
    app_ref STRING,
    cust_key BIGINT,
    product_key BIGINT,
    channel STRING,
    req_amt DECIMAL(18,2),
    outcome STRING,
    decision_hrs DOUBLE,
    attrs MAP<STRING,STRING>
)
COMMENT 'Loan application fact.'
PARTITIONED BY (app_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/f_loan_app';

-- Daily account snapshot.
CREATE TABLE IF NOT EXISTS synth_core.s_account_daily (
    acct_key BIGINT,
    cust_key BIGINT,
    product_key BIGINT,
    balance_amt DECIMAL(18,2),
    limit_amt DECIMAL(18,2),
    utilisation DOUBLE,
    dpd INT,
    acct_status STRING
)
COMMENT 'Daily account snapshot.'
PARTITIONED BY (snap_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/s_account_daily';

-- Rolling transaction window features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.ft_txn_windows (
    cust_key BIGINT,
    txn_cnt_7d INT,
    txn_cnt_30d INT,
    amt_usd_30d DECIMAL(18,2),
    max_amt_30d DECIMAL(18,2),
    merchants_30d INT
)
COMMENT 'Rolling transaction window features.'
PARTITIONED BY (asof_dt STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/ft_txn_windows';

-- Utilisation and delinquency features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.ft_account_health (
    cust_key BIGINT,
    avg_util_30d DOUBLE,
    util_trend_90d DOUBLE,
    max_dpd_90d INT
)
COMMENT 'Utilisation and delinquency features.'
PARTITIONED BY (asof_dt STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/ft_account_health';

-- Contact-centre behaviour features.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.ft_contact_signals (
    cust_key BIGINT,
    contacts_30d INT,
    complaints_90d INT,
    avg_sentiment_30d DOUBLE,
    top_labels ARRAY<STRING>
)
COMMENT 'Contact-centre behaviour features.'
PARTITIONED BY (asof_dt STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/ft_contact_signals';

-- Model-ready customer profile with a sparse feature map.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.ft_customer_profile (
    cust_key BIGINT,
    vendor_score INT,
    tenure_mths INT,
    risk_flags ARRAY<STRING>,
    feature_map MAP<STRING,DOUBLE>
)
COMMENT 'Model-ready customer profile with a sparse feature map.'
PARTITIONED BY (asof_dt STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/ft_customer_profile';

-- Batch probability-of-default scores.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_features.score_output (
    cust_key BIGINT,
    model_ver STRING,
    pd_score DOUBLE,
    band STRING,
    scored_at TIMESTAMP,
    arm STRING
)
COMMENT 'Batch probability-of-default scores.'
PARTITIONED BY (score_dt STRING, model_id STRING)
STORED AS PARQUET
LOCATION '/user/analytics/features/score_output';

-- One row per job run.
CREATE TABLE IF NOT EXISTS synth_audit.run_log (
    run_id STRING,
    job STRING,
    status STRING,
    started_at TIMESTAMP,
    ended_at TIMESTAMP,
    rows_out BIGINT,
    err_msg STRING
)
COMMENT 'One row per job run.'
PARTITIONED BY (run_dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\001'
STORED AS TEXTFILE
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/run_log';

-- Data-quality check outcomes.
CREATE TABLE IF NOT EXISTS synth_audit.dq_outcome (
    table_fqn STRING,
    checks ARRAY<STRUCT<check_name:STRING,passed:BOOLEAN,bad_rows:BIGINT>>,
    checked_at TIMESTAMP,
    verdict STRING
)
COMMENT 'Data-quality check outcomes.'
PARTITIONED BY (run_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/dq_outcome';

-- Hive ACID batch control table.
CREATE TABLE IF NOT EXISTS synth_audit.batch_ctrl (
    batch_no STRING,
    feed STRING,
    business_dt STRING,
    state STRING,
    row_cnt BIGINT,
    opened_at TIMESTAMP,
    closed_at TIMESTAMP
)
COMMENT 'Hive ACID batch control table.'
CLUSTERED BY (batch_no) INTO 4 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db/batch_ctrl'
TBLPROPERTIES ('transactional' = 'true');
