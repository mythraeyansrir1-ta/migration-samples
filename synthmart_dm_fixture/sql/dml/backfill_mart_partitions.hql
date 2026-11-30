-- Backfill helper for the period-partitioned insight marts.
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/dml/backfill_mart_partitions.hql -hivevar period=202507
-- Pre-creates empty partitions (Impala dashboards expect every month) and rebuilds product penetration.
-- Python equivalent: src/synthmart/Scripts/backfill_periods.py

ALTER TABLE SYNTH_MART.mart_product_penetration ADD IF NOT EXISTS PARTITION (period='${hivevar:period}');
ALTER TABLE SYNTH_MART.mart_revenue_attribution ADD IF NOT EXISTS PARTITION (period='${hivevar:period}');
ALTER TABLE SYNTH_MART.mart_credit_exposure ADD IF NOT EXISTS PARTITION (period='${hivevar:period}');

INSERT OVERWRITE TABLE SYNTH_MART.mart_product_penetration PARTITION (period='${hivevar:period}')
SELECT n.region_cd,
       n.product_family,
       CAST(n.cust_cnt / d.region_cust AS FLOAT) AS penetration_pct,
       CAST(n.cust_cnt AS INT)                   AS cust_cnt
FROM (
    SELECT coalesce(c.region_cd, 'UNK') AS region_cd, h.product_family, count(DISTINCT h.cust_id) AS cust_cnt
    FROM SYNTH_CORE.core_product_holdings h
    JOIN SYNTH_CORE.core_customer_dim c ON c.cust_id = h.cust_id AND c.is_active = 1
    WHERE h.period = '${hivevar:period}' AND h.holding_flag = 1
    GROUP BY coalesce(c.region_cd, 'UNK'), h.product_family
) n
JOIN (
    SELECT coalesce(region_cd, 'UNK') AS region_cd, count(DISTINCT cust_id) AS region_cust
    FROM SYNTH_CORE.core_customer_dim
    WHERE is_active = 1
    GROUP BY coalesce(region_cd, 'UNK')
) d ON d.region_cd = n.region_cd
WHERE d.region_cust >= 25;
