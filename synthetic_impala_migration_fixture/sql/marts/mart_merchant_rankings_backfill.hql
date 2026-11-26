-- Backfill merchant rankings for a range of months (dynamic partition month_key).
-- Variables: ${hivevar:start_date}, ${hivevar:end_date}

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET mapreduce.job.reduces=64;

INSERT OVERWRITE TABLE synth_mart.merchant_rankings PARTITION (month_key)
SELECT merchant_sk,
       merchant_name,
       category_group,
       txn_count,
       amount_base_sum,
       RANK() OVER (PARTITION BY month_key, category_group ORDER BY amount_base_sum DESC) AS rank_in_category,
       month_key
FROM (
    SELECT m.merchant_sk,
           m.merchant_name,
           m.category_group,
           SUBSTR(t.txn_date, 1, 7)                    AS month_key,
           COUNT(*)                                    AS txn_count,
           CAST(SUM(t.amount_base) AS DECIMAL(22,2))   AS amount_base_sum
    FROM synth_core.fact_transaction t
    JOIN synth_core.dim_merchant m
      ON t.merchant_sk = m.merchant_sk
    WHERE t.txn_date BETWEEN '${hivevar:start_date}' AND '${hivevar:end_date}'
      AND t.status = 'POSTED'
      AND t.is_reversal = false
    GROUP BY m.merchant_sk, m.merchant_name, m.category_group, SUBSTR(t.txn_date, 1, 7)
) monthly;
