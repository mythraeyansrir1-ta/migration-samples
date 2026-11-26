-- SYNTH_CORE facts
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/04_synth_core_facts.hql

-- Transaction fact at line grain.
CREATE TABLE IF NOT EXISTS synth_core.fact_transaction (
    txn_id STRING,
    account_sk BIGINT,
    customer_sk BIGINT,
    merchant_sk BIGINT,
    txn_ts TIMESTAMP,
    amount_local DECIMAL(18,2),
    currency_code STRING,
    amount_base DECIMAL(18,2),
    channel STRING,
    txn_type STRING,
    status STRING,
    is_reversal BOOLEAN,
    load_batch_id STRING
)
COMMENT 'Transaction fact at line grain.'
PARTITIONED BY (txn_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/fact_transaction'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- Application fact, one row per application.
CREATE TABLE IF NOT EXISTS synth_core.fact_application (
    application_id STRING,
    customer_sk BIGINT,
    product_sk BIGINT,
    channel STRING,
    requested_amount DECIMAL(18,2),
    decision STRING,
    decision_hours DOUBLE,
    attributes MAP<STRING,STRING>
)
COMMENT 'Application fact, one row per application.'
PARTITIONED BY (application_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/fact_application';

-- Interaction fact.
CREATE TABLE IF NOT EXISTS synth_core.fact_interaction (
    interaction_id STRING,
    customer_sk BIGINT,
    channel STRING,
    interaction_type STRING,
    event_ts TIMESTAMP,
    duration_seconds INT,
    sentiment_score DOUBLE,
    tags ARRAY<STRING>
)
COMMENT 'Interaction fact.'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/fact_interaction';
