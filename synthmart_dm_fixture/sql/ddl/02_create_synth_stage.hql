-- DDL for SYNTH_STAGE. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/02_create_synth_stage.hql -hivevar env=dev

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

