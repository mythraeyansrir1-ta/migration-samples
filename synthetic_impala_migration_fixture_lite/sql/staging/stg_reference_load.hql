-- Load merchant and product reference data from the landing tables into staging.
-- Landing files are written by src/minimart/ingestion/jdbc_pull_reference.py.
-- Run: beeline -u "${BEELINE_URL}" --hivevar run_dt=2024-06-30 -f sql/staging/stg_reference_load.hql

SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;

INSERT OVERWRITE TABLE synth_stage.merchant_ref_stg
SELECT TRIM(m.merchant_cd),
       INITCAP(TRIM(m.merchant_name)),
       m.mcc,
       CASE
           WHEN m.mcc IN ('5411', '5422', '5499') THEN 'GROCERY'
           WHEN m.mcc IN ('5812', '5813', '5814') THEN 'DINING'
           WHEN m.mcc IN ('5541', '5542')         THEN 'FUEL'
           WHEN m.mcc BETWEEN '4000' AND '4799'   THEN 'TRAVEL'
           ELSE 'OTHER'
       END AS mcc_group,
       UPPER(m.city),
       UPPER(m.region)
FROM synth_raw.merchant_ref_raw m
WHERE m.merchant_cd IS NOT NULL AND m.merchant_cd <> 'merchant_cd';

INSERT OVERWRITE TABLE synth_stage.product_ref_stg
SELECT p.product_cd,
       p.product_name,
       UPPER(p.family),
       CAST(p.apr AS DECIMAL(9,4)),
       CAST(p.fee AS DECIMAL(18,2)),
       CASE WHEN p.active_flag IN ('Y', 'y', '1', 'true') THEN true ELSE false END
FROM (
    SELECT r.*,
           ROW_NUMBER() OVER (PARTITION BY r.product_cd ORDER BY r.product_name) AS rn
    FROM synth_raw.product_ref_raw r
) p
WHERE p.rn = 1;
