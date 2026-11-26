-- Feature coverage: share of month-end customers with a feat_store_wide row
-- and null rates for key features (HiveQL).
-- Variables: ${hivevar:run_date}, ${hivevar:month_key}

SELECT COUNT(s.customer_sk)                                              AS customers_in_snapshot,
       COUNT(f.customer_sk)                                              AS customers_with_features,
       ROUND(COUNT(f.customer_sk) / COUNT(s.customer_sk), 4)             AS coverage,
       ROUND(SUM(CASE WHEN f.bureau_score IS NULL THEN 1 ELSE 0 END) / COUNT(f.customer_sk), 4)        AS bureau_null_rate,
       ROUND(SUM(CASE WHEN f.avg_utilization_30d IS NULL THEN 1 ELSE 0 END) / COUNT(f.customer_sk), 4) AS utilization_null_rate,
       PERCENTILE_APPROX(CAST(f.tenure_months AS DOUBLE), ARRAY(0.25, 0.5, 0.75))                      AS tenure_quartiles
FROM synth_core.snap_customer_monthly s
LEFT OUTER JOIN synth_features.feat_store_wide f
  ON s.customer_sk = f.customer_sk
 AND f.feature_date = '${hivevar:run_date}'
WHERE s.snapshot_month = '${hivevar:month_key}';
