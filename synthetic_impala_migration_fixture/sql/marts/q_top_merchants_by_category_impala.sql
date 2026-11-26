-- Top 10 merchants per category group for a month (Impala).
-- impala-shell --var=month_key=2024-03 -f sql/marts/q_top_merchants_by_category_impala.sql

SELECT category_group, merchant_name, city, region, txn_count, amount_base_sum, rn
FROM (
    SELECT r.category_group,
           r.merchant_name,
           m.city,
           m.region,
           r.txn_count,
           r.amount_base_sum,
           ROW_NUMBER() OVER (PARTITION BY r.category_group ORDER BY r.amount_base_sum DESC) AS rn
    FROM synth_mart.merchant_rankings r
    JOIN [BROADCAST] synth_core.dim_merchant m
      ON r.merchant_sk = m.merchant_sk
    WHERE r.month_key = '${var:month_key}'
) ranked
WHERE rn <= 10
ORDER BY category_group, rn;
