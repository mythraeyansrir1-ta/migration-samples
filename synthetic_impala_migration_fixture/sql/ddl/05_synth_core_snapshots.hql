-- SYNTH_CORE snapshots and bridge
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/05_synth_core_snapshots.hql

-- Daily account balance snapshot.
CREATE TABLE IF NOT EXISTS synth_core.snap_account_daily (
    account_sk BIGINT,
    customer_sk BIGINT,
    product_sk BIGINT,
    balance DECIMAL(18,2),
    credit_limit DECIMAL(18,2),
    utilization DOUBLE,
    days_past_due INT,
    status STRING
)
COMMENT 'Daily account balance snapshot.'
PARTITIONED BY (snapshot_date STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/snap_account_daily';

-- Month-end customer snapshot.
CREATE TABLE IF NOT EXISTS synth_core.snap_customer_monthly (
    customer_sk BIGINT,
    active_accounts INT,
    total_balance DECIMAL(18,2),
    total_limit DECIMAL(18,2),
    txn_count_30d INT,
    txn_amount_30d DECIMAL(18,2),
    interaction_count_30d INT
)
COMMENT 'Month-end customer snapshot.'
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/snap_customer_monthly';

-- Many-to-many customer/account relationship bridge.
CREATE TABLE IF NOT EXISTS synth_core.bridge_customer_account (
    customer_sk BIGINT,
    account_sk BIGINT,
    relationship_type STRING,
    valid_from DATE,
    valid_to DATE
)
COMMENT 'Many-to-many customer/account relationship bridge.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db/bridge_customer_account';
