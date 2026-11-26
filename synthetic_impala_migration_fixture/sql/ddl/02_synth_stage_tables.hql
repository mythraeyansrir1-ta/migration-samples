-- SYNTH_STAGE typed staging tables
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/02_synth_stage_tables.hql

-- Typed and de-duplicated accounts.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.accounts_stg (
    account_id STRING,
    customer_id STRING,
    product_code STRING,
    branch_code STRING,
    open_date DATE,
    close_date DATE,
    status STRING,
    credit_limit DECIMAL(18,2),
    current_balance DECIMAL(18,2),
    currency_code STRING,
    record_hash STRING,
    ingest_ts TIMESTAMP
)
COMMENT 'Typed and de-duplicated accounts.'
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/accounts_stg'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY', 'external.table.purge' = 'true');

-- Typed customers with masked e-mail.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.customers_stg (
    customer_id STRING,
    first_name STRING,
    last_name STRING,
    birth_year INT,
    email_masked STRING,
    phone_numbers ARRAY<STRING>,
    address STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>,
    segment STRING,
    created_ts TIMESTAMP,
    record_hash STRING,
    ingest_ts TIMESTAMP
)
COMMENT 'Typed customers with masked e-mail.'
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/customers_stg'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- Typed transactions re-partitioned by business date.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.transactions_stg (
    txn_id STRING,
    account_id STRING,
    merchant_id STRING,
    txn_ts TIMESTAMP,
    amount DECIMAL(18,2),
    currency_code STRING,
    channel STRING,
    txn_type STRING,
    status STRING,
    ingest_ts TIMESTAMP
)
COMMENT 'Typed transactions re-partitioned by business date.'
PARTITIONED BY (txn_date STRING, batch_id STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/transactions_stg'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- Typed product reference.
CREATE TABLE IF NOT EXISTS synth_stage.products_stg (
    product_code STRING,
    product_name STRING,
    product_family STRING,
    interest_rate DECIMAL(9,4),
    annual_fee DECIMAL(18,2),
    launch_date DATE,
    is_active BOOLEAN
)
COMMENT 'Typed product reference.'
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/products_stg'
TBLPROPERTIES ('orc.compress' = 'ZLIB');

-- Typed application events.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.applications_stg (
    application_id STRING,
    customer_id STRING,
    product_code STRING,
    channel STRING,
    requested_amount DECIMAL(18,2),
    submitted_ts TIMESTAMP,
    decision STRING,
    decision_ts TIMESTAMP,
    attributes MAP<STRING,STRING>,
    ingest_ts TIMESTAMP
)
COMMENT 'Typed application events.'
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/applications_stg';

-- Typed interaction events.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.interactions_stg (
    interaction_id STRING,
    customer_id STRING,
    channel STRING,
    interaction_type STRING,
    event_ts TIMESTAMP,
    duration_seconds INT,
    sentiment_score DOUBLE,
    tags ARRAY<STRING>
)
COMMENT 'Typed interaction events.'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/interactions_stg';

-- Typed merchant reference.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.merchants_stg (
    merchant_id STRING,
    merchant_name STRING,
    category_code STRING,
    city STRING,
    region STRING,
    onboard_date DATE
)
COMMENT 'Typed merchant reference.'
STORED AS PARQUET
LOCATION '/data/curated/stage/merchants_stg';

-- Typed FX rates.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.fx_rates_stg (
    rate_date DATE,
    from_currency STRING,
    to_currency STRING,
    rate DECIMAL(18,8)
)
COMMENT 'Typed FX rates.'
PARTITIONED BY (load_date STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/fx_rates_stg';

-- Typed bureau scores, latest per customer per batch.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.bureau_scores_stg (
    customer_id STRING,
    bureau_score INT,
    score_band STRING,
    inquiry_count_6m INT,
    delinquency_flags ARRAY<STRING>,
    report_date DATE
)
COMMENT 'Typed bureau scores, latest per customer per batch.'
PARTITIONED BY (batch_id STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/bureau_scores_stg';

-- Rows rejected by ingestion validation, kept for replay.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.rejected_records (
    record_payload STRING,
    reject_reason STRING,
    rejected_ts TIMESTAMP
)
COMMENT 'Rows rejected by ingestion validation, kept for replay.'
PARTITIONED BY (load_date STRING, source_name STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/rejected_records';
