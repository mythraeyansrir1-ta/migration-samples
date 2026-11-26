-- Stage the merchant reference extracted from the operations database
-- (src/synthmart/ingestion/jdbc_extract_ops_db.py writes the landing files).
-- Duplicate merchant_ids keep the most recently onboarded row.

INSERT OVERWRITE TABLE synth_stage.merchants_stg
SELECT merchant_id, merchant_name, category_code, city, region, onboard_date
FROM (
    SELECT TRIM(m.merchant_id)                     AS merchant_id,
           INITCAP(TRIM(m.merchant_name))          AS merchant_name,
           LPAD(TRIM(m.category_code), 4, '0')     AS category_code,
           TRIM(m.city)                            AS city,
           UPPER(TRIM(m.region))                   AS region,
           CAST(TO_DATE(m.onboard_date) AS DATE)   AS onboard_date,
           ROW_NUMBER() OVER (PARTITION BY TRIM(m.merchant_id)
                              ORDER BY TO_DATE(m.onboard_date) DESC) AS rn
    FROM synth_raw.merchants_raw m
    WHERE m.merchant_id IS NOT NULL
) ranked
WHERE rn = 1;
