-- DDL for SYNTH_CORE. Generated from synthetic_table_catalog.csv; fully synthetic.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/ddl/03_create_synth_core.hql -hivevar env=dev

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

