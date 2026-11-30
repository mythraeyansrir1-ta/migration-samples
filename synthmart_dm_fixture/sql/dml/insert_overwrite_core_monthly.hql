-- Rebuild one period of SYNTH_CORE.core_monthly_balances from the daily balances.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/dml/insert_overwrite_core_monthly.hql \
--        -hivevar period=202507 -hivevar period_start=2025-07-01 -hivevar period_next=2025-08-01
-- Same logic as data_engineering/monthly_rollups.py build_monthly_balances (kept for ops reruns).

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

INSERT OVERWRITE TABLE SYNTH_CORE.core_monthly_balances PARTITION (period='${hivevar:period}')
SELECT r.cust_id,
       r.product_family,
       to_date(max(r.business_date))                                   AS month_end_dt,
       CAST(avg(r.bal) AS DECIMAL(18,2))                               AS avg_bal,
       CAST(max(CASE WHEN r.rn = 1 THEN r.bal END) AS DECIMAL(18,2))   AS end_bal,
       CAST(max(r.bal) AS DECIMAL(18,2))                               AS max_bal,
       CAST(min(r.bal) AS DECIMAL(18,2))                               AS min_bal
FROM (
    SELECT d.cust_id, d.product_family, d.business_date, d.bal,
           row_number() OVER (PARTITION BY d.cust_id, d.product_family ORDER BY d.business_date DESC) AS rn
    FROM (
        SELECT cust_id, product_family, business_date, sum(ledger_bal) AS bal
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date >= '${hivevar:period_start}'
          AND business_date <  '${hivevar:period_next}'
        GROUP BY cust_id, product_family, business_date
    ) d
) r
GROUP BY r.cust_id, r.product_family;
