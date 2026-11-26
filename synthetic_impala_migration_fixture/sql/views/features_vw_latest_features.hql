-- View synth_features.vw_latest_features
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/views/features_vw_latest_features.hql

-- Hive 1.x/2.x did not support scalar subqueries in WHERE everywhere, so the
-- latest partition is resolved through a join instead.
CREATE VIEW IF NOT EXISTS synth_features.vw_latest_features AS
SELECT f.customer_sk,
       f.txn_count_30d,
       f.amount_sum_30d,
       f.avg_utilization_30d,
       f.max_dpd_90d,
       f.interactions_30d,
       f.complaints_90d,
       f.applications_180d,
       f.bureau_score,
       f.tenure_months,
       f.feature_date
FROM synth_features.feat_store_wide f
JOIN (SELECT MAX(feature_date) AS max_feature_date
      FROM synth_features.feat_store_wide) m
  ON f.feature_date = m.max_feature_date;
