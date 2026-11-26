-- SYNTH_RAW and SYNTH_STAGE tables. Fictional fixture DDL.
-- Run: beeline -u "${BEELINE_URL}" --hivevar hcat_jar=... -f sql/ddl/01_raw_stage.hql

CREATE DATABASE IF NOT EXISTS synth_raw COMMENT 'External landing tables over delivered files';

CREATE DATABASE IF NOT EXISTS synth_stage COMMENT 'Typed staging tables';

ADD JAR ${hivevar:hcat_jar};

-- Comma-delimited account master extract.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.acct_master_raw (
    acct_no STRING,
    cust_no STRING,
    product_cd STRING,
    opened_on STRING,
    closed_on STRING,
    acct_status STRING,
    limit_amt STRING,
    balance_amt STRING,
    ccy STRING
)
COMMENT 'Comma-delimited account master extract.'
PARTITIONED BY (load_dt STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/data/landing/acct_master'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Customer profile feed (JSON lines).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.cust_profile_raw (
    cust_no STRING,
    display_name STRING,
    birth_yr INT,
    email STRING,
    phones ARRAY<STRING>,
    addr STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>,
    tier STRING,
    created_at STRING
)
COMMENT 'Customer profile feed (JSON lines).'
PARTITIONED BY (load_dt STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/landing/cust_profile';

-- Pipe-delimited transaction events, several batches per day.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.txn_events_raw (
    txn_ref STRING,
    acct_no STRING,
    merchant_cd STRING,
    event_ts STRING,
    amt STRING,
    ccy STRING,
    channel STRING,
    txn_kind STRING
)
COMMENT 'Pipe-delimited transaction events, several batches per day.'
PARTITIONED BY (load_dt STRING, batch_no STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '|'
STORED AS TEXTFILE
LOCATION '/data/landing/txn_events'
TBLPROPERTIES ('serialization.null.format' = '');

-- Product reference (quoted CSV).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.product_ref_raw (
    product_cd STRING,
    product_name STRING,
    family STRING,
    apr STRING,
    fee STRING,
    active_flag STRING
)
COMMENT 'Product reference (quoted CSV).'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ('separatorChar' = ',', 'quoteChar' = '"')
STORED AS TEXTFILE
LOCATION '/data/landing/product_ref'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Loan application events (Avro).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.loan_app_raw (
    app_ref STRING,
    cust_no STRING,
    product_cd STRING,
    channel STRING,
    req_amt DOUBLE,
    submitted_at STRING,
    outcome STRING,
    decided_at STRING,
    attrs MAP<STRING,STRING>
)
COMMENT 'Loan application events (Avro).'
PARTITIONED BY (load_dt STRING)
STORED AS AVRO
LOCATION '/data/landing/loan_app'
TBLPROPERTIES ('avro.schema.url' = '/data/landing/_schemas/loan_app_v2.avsc');

-- Customer contact events (JSON lines).
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.contact_events_raw (
    contact_ref STRING,
    cust_no STRING,
    channel STRING,
    reason STRING,
    event_ts STRING,
    handle_secs INT,
    sentiment DOUBLE,
    labels ARRAY<STRING>
)
COMMENT 'Customer contact events (JSON lines).'
PARTITIONED BY (event_dt STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/landing/contact_events';

-- Synthetic third-party risk score delivery.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.vendor_risk_raw (
    cust_no STRING,
    vendor_score INT,
    vendor_band STRING,
    enquiries_6m INT,
    flags ARRAY<STRING>,
    as_of STRING
)
COMMENT 'Synthetic third-party risk score delivery.'
PARTITIONED BY (batch_no STRING)
STORED AS PARQUET
LOCATION '/data/landing/vendor_risk';

-- Tab-delimited merchant reference pulled from the ops database.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.merchant_ref_raw (
    merchant_cd STRING,
    merchant_name STRING,
    mcc STRING,
    city STRING,
    region STRING
)
COMMENT 'Tab-delimited merchant reference pulled from the ops database.'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '/data/landing/merchant_ref';

-- Typed account master.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.acct_master_stg (
    acct_no STRING,
    cust_no STRING,
    product_cd STRING,
    opened_on DATE,
    closed_on DATE,
    acct_status STRING,
    limit_amt DECIMAL(18,2),
    balance_amt DECIMAL(18,2),
    ccy STRING,
    row_hash STRING,
    loaded_at TIMESTAMP
)
COMMENT 'Typed account master.'
PARTITIONED BY (load_dt STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/acct_master_stg'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- Typed customer profiles with masked e-mail.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.cust_profile_stg (
    cust_no STRING,
    display_name STRING,
    birth_yr INT,
    email_masked STRING,
    phones ARRAY<STRING>,
    addr STRUCT<street:STRING,city:STRING,region:STRING,postcode:STRING>,
    tier STRING,
    created_at TIMESTAMP,
    row_hash STRING,
    loaded_at TIMESTAMP
)
COMMENT 'Typed customer profiles with masked e-mail.'
PARTITIONED BY (load_dt STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/cust_profile_stg';

-- Typed transactions partitioned by business date and batch.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.txn_events_stg (
    txn_ref STRING,
    acct_no STRING,
    merchant_cd STRING,
    event_ts TIMESTAMP,
    amt DECIMAL(18,2),
    ccy STRING,
    channel STRING,
    txn_kind STRING,
    loaded_at TIMESTAMP
)
COMMENT 'Typed transactions partitioned by business date and batch.'
PARTITIONED BY (txn_dt STRING, batch_no STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/txn_events_stg';

-- Typed product reference.
CREATE TABLE IF NOT EXISTS synth_stage.product_ref_stg (
    product_cd STRING,
    product_name STRING,
    family STRING,
    apr DECIMAL(9,4),
    fee DECIMAL(18,2),
    active_flag BOOLEAN
)
COMMENT 'Typed product reference.'
STORED AS ORC
LOCATION '/warehouse/tablespace/managed/hive/synth_stage.db/product_ref_stg'
TBLPROPERTIES ('orc.compress' = 'ZLIB');

-- Typed loan applications.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.loan_app_stg (
    app_ref STRING,
    cust_no STRING,
    product_cd STRING,
    channel STRING,
    req_amt DECIMAL(18,2),
    submitted_at TIMESTAMP,
    outcome STRING,
    decided_at TIMESTAMP,
    attrs MAP<STRING,STRING>
)
COMMENT 'Typed loan applications.'
PARTITIONED BY (load_dt STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/loan_app_stg';

-- Typed contact events.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.contact_events_stg (
    contact_ref STRING,
    cust_no STRING,
    channel STRING,
    reason STRING,
    event_ts TIMESTAMP,
    handle_secs INT,
    sentiment DOUBLE,
    labels ARRAY<STRING>
)
COMMENT 'Typed contact events.'
PARTITIONED BY (event_dt STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/contact_events_stg';

-- Latest vendor risk score per customer per batch.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.vendor_risk_stg (
    cust_no STRING,
    vendor_score INT,
    vendor_band STRING,
    enquiries_6m INT,
    flags ARRAY<STRING>,
    as_of DATE
)
COMMENT 'Latest vendor risk score per customer per batch.'
PARTITIONED BY (batch_no STRING)
STORED AS PARQUET
LOCATION '/data/curated/stage/vendor_risk_stg';

-- Typed merchant reference with MCC grouping.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_stage.merchant_ref_stg (
    merchant_cd STRING,
    merchant_name STRING,
    mcc STRING,
    mcc_group STRING,
    city STRING,
    region STRING
)
COMMENT 'Typed merchant reference with MCC grouping.'
STORED AS PARQUET
LOCATION '/data/curated/stage/merchant_ref_stg';
