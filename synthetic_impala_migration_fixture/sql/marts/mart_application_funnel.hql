-- Monthly application funnel by channel and product family (HiveQL).
-- Rebuilds every application_month touched since ${hivevar:start_date}.
-- Variables: ${hivevar:start_date}, ${hivevar:run_date}

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.auto.convert.join=true;

INSERT OVERWRITE TABLE synth_mart.application_funnel PARTITION (application_month)
SELECT f.channel,
       p.product_family,
       COUNT(*)                                                         AS submitted,
       SUM(CASE WHEN f.decision = 'APPROVED' THEN 1 ELSE 0 END)         AS approved,
       SUM(CASE WHEN f.decision = 'DECLINED' THEN 1 ELSE 0 END)         AS declined,
       ROUND(SUM(CASE WHEN f.decision = 'APPROVED' THEN 1 ELSE 0 END) / COUNT(*), 4) AS approval_rate,
       PERCENTILE_APPROX(f.decision_hours, 0.5)                         AS median_decision_hours,
       SUBSTR(f.application_date, 1, 7)                                 AS application_month
FROM synth_core.fact_application f
JOIN synth_core.dim_product p
  ON f.product_sk = p.product_sk
WHERE f.application_date >= CONCAT(SUBSTR('${hivevar:start_date}', 1, 7), '-01')
  AND f.application_date <= '${hivevar:run_date}'
GROUP BY f.channel, p.product_family, SUBSTR(f.application_date, 1, 7);
