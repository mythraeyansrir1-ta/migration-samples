-- SYNTH_RAW landing tables (external, mixed text/JSON/CSV/Avro/Parquet)
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/01_synth_raw_tables.hql

ADD JAR ${hivevar:hcatalog_jar};

-- Daily account extract delivered as comma-delimited text.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.accounts_raw (
    account_id STRING,
    customer_id STRING,
    product_code STRING,
    branch_code STRING,
    open_date STRING,
    close_date STRING,
    status STRING,
    credit_limit STRING,
    current_balance STRING,
    currency_code STRING
)
COMMENT 'Daily account extract delivered as comma-delimited text.'
PARTITIONED BY (load_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/landing/accounts'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Customer profile feed delivered as JSON lines.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.customers_raw (
    customer_id STRING,
    first_name STRING,
    last_name STRING,
    birth_year INT,
    email STRING,
    phone_numbers ARRAY<STRING>,
    address STRUCT<line1:STRING,city:STRING,region:STRING,postal_code:STRING,country:STRING>,
    segment STRING,
    created_ts STRING
)
COMMENT 'Customer profile feed delivered as JSON lines.'
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/landing/customers';

-- Pipe-delimited card and transfer transactions, several batches per day.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.transactions_raw (
    txn_id STRING,
    account_id STRING,
    merchant_id STRING,
    txn_ts STRING,
    amount STRING,
    currency_code STRING,
    channel STRING,
    txn_type STRING,
    status STRING
)
COMMENT 'Pipe-delimited card and transfer transactions, several batches per day.'
PARTITIONED BY (load_date STRING, batch_id STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '|'
STORED AS TEXTFILE
LOCATION '/data/landing/transactions'
TBLPROPERTIES ('serialization.null.format' = '');

-- Product reference list (quoted CSV).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.products_raw (
    product_code STRING,
    product_name STRING,
    product_family STRING,
    interest_rate STRING,
    annual_fee STRING,
    launch_date STRING,
    is_active STRING
)
COMMENT 'Product reference list (quoted CSV).'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"', 'escapeChar' = '\\')
STORED AS TEXTFILE
LOCATION '/data/landing/products'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Credit application events serialized as Avro.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.applications_raw (
    application_id STRING,
    customer_id STRING,
    product_code STRING,
    channel STRING,
    requested_amount DOUBLE,
    submitted_ts STRING,
    decision STRING,
    decision_ts STRING,
    attributes MAP<STRING,STRING>
)
COMMENT 'Credit application events serialized as Avro.'
PARTITIONED BY (load_date STRING)
STORED AS AVRO
LOCATION '/data/landing/applications'
TBLPROPERTIES ('avro.schema.url' = '/data/landing/_schemas/application_v3.avsc');

-- Customer contact-centre and app interaction events (JSON lines).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.interactions_raw (
    interaction_id STRING,
    customer_id STRING,
    channel STRING,
    interaction_type STRING,
    event_ts STRING,
    duration_seconds INT,
    sentiment_score DOUBLE,
    tags ARRAY<STRING>
)
COMMENT 'Customer contact-centre and app interaction events (JSON lines).'
PARTITIONED BY (event_date STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/landing/interactions';

-- Tab-delimited merchant reference extracted from the operations database.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.merchants_raw (
    merchant_id STRING,
    merchant_name STRING,
    category_code STRING,
    city STRING,
    region STRING,
    onboard_date STRING
)
COMMENT 'Tab-delimited merchant reference extracted from the operations database.'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/data/landing/merchants';

-- Branch reference list.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.branches_raw (
    branch_code STRING,
    branch_name STRING,
    region STRING,
    opened_date STRING
)
COMMENT 'Branch reference list.'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/landing/branches'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Daily reference FX rates (quoted CSV).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.fx_rates_raw (
    rate_date STRING,
    from_currency STRING,
    to_currency STRING,
    rate STRING
)
COMMENT 'Daily reference FX rates (quoted CSV).'
PARTITIONED BY (load_date STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"', 'escapeChar' = '\\')
STORED AS TEXTFILE
LOCATION '/data/landing/fx_rates';

-- Synthetic external bureau score deliveries.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.bureau_scores_raw (
    customer_id STRING,
    bureau_score INT,
    score_band STRING,
    inquiry_count_6m INT,
    delinquency_flags ARRAY<STRING>,
    report_date STRING
)
COMMENT 'Synthetic external bureau score deliveries.'
PARTITIONED BY (batch_id STRING)
STORED AS PARQUET
LOCATION '/data/landing/bureau';

-- Partitions for external landing tables are registered by
-- src/synthmart/ingestion/partition_registrar.py and sql/maintenance/msck_repair_raw.hql
