-- Fallback rebuild of synth_mart.customer_360 as a Hive CTAS, used when the
-- Spark builder (src/synthmart/analytics/customer_360_builder.py) cannot run.
-- Note: Impala cannot CTAS complex types (products_held is ARRAY<STRING>), so
-- this fallback is HiveQL. CTAS recreates the table as MANAGED, not EXTERNAL;
-- the next Spark run re-registers it from sql/ddl/07_synth_mart_tables_impala.sql.
-- Variables: ${hivevar:run_date}

DROP TABLE IF EXISTS synth_mart.customer_360;

CREATE TABLE synth_mart.customer_360
STORED AS PARQUET
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db/customer_360'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY')
AS
SELECT c.customer_sk,
       c.customer_id,
       c.segment,
       c.region,
       CAST(COALESCE(bal.active_accounts, 0) AS INT)       AS active_accounts,
       CAST(COALESCE(bal.total_balance, 0) AS DECIMAL(18,2)) AS total_balance,
       CAST(COALESCE(v.txn_count_30d, 0) AS INT)           AS txn_count_30d,
       sc.score                                            AS latest_risk_score,
       sc.score_band                                       AS risk_band,
       ix.last_interaction_ts,
       prod.products_held
FROM synth_core.vw_customer_current c
LEFT JOIN (
    SELECT customer_sk,
           SUM(CASE WHEN status = 'ACTIVE' THEN 1 ELSE 0 END) AS active_accounts,
           SUM(balance)                                       AS total_balance
    FROM synth_core.snap_account_daily
    WHERE snapshot_date = '${hivevar:run_date}'
    GROUP BY customer_sk
) bal ON c.customer_sk = bal.customer_sk
LEFT JOIN synth_features.feat_txn_velocity v
  ON c.customer_sk = v.customer_sk AND v.feature_date = '${hivevar:run_date}'
LEFT JOIN (
    SELECT customer_sk, score, score_band
    FROM (
        SELECT customer_sk, score, score_band,
               ROW_NUMBER() OVER (PARTITION BY customer_sk ORDER BY score_date DESC, scored_ts DESC) AS rn
        FROM synth_features.model_scores
        WHERE model_name = 'risk_pd'
    ) s
    WHERE rn = 1
) sc ON c.customer_sk = sc.customer_sk
LEFT JOIN (
    SELECT customer_sk, MAX(event_ts) AS last_interaction_ts
    FROM synth_core.fact_interaction
    WHERE event_date >= DATE_SUB('${hivevar:run_date}', 365)
    GROUP BY customer_sk
) ix ON c.customer_sk = ix.customer_sk
LEFT JOIN (
    SELECT b.customer_sk, COLLECT_SET(p.product_family) AS products_held
    FROM synth_core.bridge_customer_account b
    JOIN synth_core.dim_account a ON b.account_sk = a.account_sk AND a.is_current = true
    JOIN synth_core.dim_product p ON a.product_code = p.product_code
    WHERE b.valid_to >= CAST('${hivevar:run_date}' AS DATE)
    GROUP BY b.customer_sk
) prod ON c.customer_sk = prod.customer_sk;
