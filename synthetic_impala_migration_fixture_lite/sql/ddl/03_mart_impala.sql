-- SYNTH_MART tables and the KPI view, created through Impala. Fictional fixture DDL.
-- Run: impala-shell -i ${IMPALA_HOST} -k --ssl -f sql/ddl/03_mart_impala.sql

CREATE DATABASE IF NOT EXISTS synth_mart COMMENT 'Impala-facing marts';

-- Daily KPIs by channel.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.m_daily_channel_kpi (
    channel STRING,
    txn_kind STRING,
    txn_cnt BIGINT,
    amt_usd DECIMAL(22,2),
    customers BIGINT
)
COMMENT 'Daily KPIs by channel.'
PARTITIONED BY (txn_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/m_daily_channel_kpi';

-- Monthly product book.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.m_monthly_product (
    product_key BIGINT,
    product_name STRING,
    open_accts BIGINT,
    new_accts BIGINT,
    balance_total DECIMAL(22,2)
)
COMMENT 'Monthly product book.'
PARTITIONED BY (month_id STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/m_monthly_product';

-- One row per customer; rebuilt nightly by Impala CTAS.
CREATE TABLE IF NOT EXISTS synth_mart.m_customer_summary (
    cust_key BIGINT,
    cust_no STRING,
    tier STRING,
    region STRING,
    open_accts BIGINT,
    balance_total DECIMAL(22,2),
    latest_pd DOUBLE,
    band STRING
)
COMMENT 'One row per customer; rebuilt nightly by Impala CTAS.'
STORED AS PARQUET
LOCATION '/warehouse/tablespace/managed/hive/synth_mart.db/m_customer_summary';

-- Exposure by product family and score band.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.m_risk_bands (
    family STRING,
    band STRING,
    accts BIGINT,
    exposure DECIMAL(22,2),
    avg_util DOUBLE,
    dpd30_cnt BIGINT
)
COMMENT 'Exposure by product family and score band.'
PARTITIONED BY (snap_dt STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/m_risk_bands';

-- Monthly application funnel.
CREATE EXTERNAL TABLE IF NOT EXISTS synth_mart.m_app_funnel (
    channel STRING,
    family STRING,
    submitted BIGINT,
    approved BIGINT,
    declined BIGINT,
    approval_rate DOUBLE
)
COMMENT 'Monthly application funnel.'
PARTITIONED BY (month_id STRING)
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/m_app_funnel';

-- Impala view over the two daily marts.
CREATE VIEW IF NOT EXISTS synth_mart.v_kpi_board AS
SELECT k.txn_dt,
       SUM(k.txn_cnt)  AS txn_cnt,
       SUM(k.amt_usd)  AS amt_usd,
       MAX(r.exposure) AS exposure
FROM synth_mart.m_daily_channel_kpi k
LEFT JOIN (SELECT snap_dt, SUM(exposure) AS exposure
           FROM synth_mart.m_risk_bands GROUP BY snap_dt) r
  ON k.txn_dt = r.snap_dt
GROUP BY k.txn_dt;

INVALIDATE METADATA synth_mart.m_daily_channel_kpi;
INVALIDATE METADATA synth_mart.m_monthly_product;
INVALIDATE METADATA synth_mart.m_customer_summary;
INVALIDATE METADATA synth_mart.m_risk_bands;
INVALIDATE METADATA synth_mart.m_app_funnel;
