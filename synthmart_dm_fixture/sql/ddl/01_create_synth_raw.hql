-- DDL for SYNTH_RAW. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/01_create_synth_raw.hql -hivevar env=dev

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

-- General ledger balances
CREATE EXTERNAL TABLE IF NOT EXISTS SYNTH_RAW.raw_gl_balances (
    gl_acct_cd STRING,
    branch_id STRING,
    business_date DATE,
    gl_balance DECIMAL(20,2),
    currency_cd STRING
)
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/landing/synth_raw/raw_gl_balances'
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

