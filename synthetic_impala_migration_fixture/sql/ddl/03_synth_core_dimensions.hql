-- SYNTH_CORE dimensions (bucketed ORC for SCD2 dims)
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/03_synth_core_dimensions.hql

-- Type-2 customer dimension.
CREATE TABLE IF NOT EXISTS synth_core.dim_customer (
    customer_sk BIGINT,
    customer_id STRING,
    full_name STRING,
    birth_year INT,
    email_masked STRING,
    primary_phone STRING,
    address STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>,
    segment STRING,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN,
    record_hash STRING
)
COMMENT 'Type-2 customer dimension.'
CLUSTERED BY (customer_id) SORTED BY (customer_id) INTO 16 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_customer'
TBLPROPERTIES ('orc.compress' = 'ZLIB', 'transactional' = 'false');

-- Type-2 account dimension.
CREATE TABLE IF NOT EXISTS synth_core.dim_account (
    account_sk BIGINT,
    account_id STRING,
    customer_id STRING,
    product_code STRING,
    branch_code STRING,
    open_date DATE,
    close_date DATE,
    status STRING,
    credit_limit DECIMAL(18,2),
    currency_code STRING,
    effective_from DATE,
    effective_to DATE,
    is_current BOOLEAN
)
COMMENT 'Type-2 account dimension.'
CLUSTERED BY (account_id) SORTED BY (account_id) INTO 16 BUCKETS
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_account'
TBLPROPERTIES ('orc.compress' = 'ZLIB', 'transactional' = 'false');

-- Product dimension (type-1).
CREATE TABLE IF NOT EXISTS synth_core.dim_product (
    product_sk BIGINT,
    product_code STRING,
    product_name STRING,
    product_family STRING,
    interest_rate DECIMAL(9,4),
    annual_fee DECIMAL(18,2),
    launch_date DATE,
    is_active BOOLEAN
)
COMMENT 'Product dimension (type-1).'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_product';

-- Merchant dimension (type-1).
CREATE TABLE IF NOT EXISTS synth_core.dim_merchant (
    merchant_sk BIGINT,
    merchant_id STRING,
    merchant_name STRING,
    category_code STRING,
    category_group STRING,
    city STRING,
    region STRING,
    onboard_date DATE
)
COMMENT 'Merchant dimension (type-1).'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_merchant';

-- Branch dimension.
CREATE TABLE IF NOT EXISTS synth_core.dim_branch (
    branch_sk INT,
    branch_code STRING,
    branch_name STRING,
    region STRING,
    opened_date DATE
)
COMMENT 'Branch dimension.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_branch';

-- Calendar dimension.
CREATE TABLE IF NOT EXISTS synth_core.dim_date (
    date_key INT,
    calendar_date DATE,
    year INT,
    quarter INT,
    month INT,
    month_key STRING,
    day_of_week INT,
    is_weekend BOOLEAN,
    is_month_end BOOLEAN
)
COMMENT 'Calendar dimension.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/dim_date';
