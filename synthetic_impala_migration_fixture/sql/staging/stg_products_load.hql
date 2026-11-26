-- Load the product reference list from the raw CSV table into staging.
-- Called from dags/wf_ingestion_daily.xml (hive2 action) and scripts/beeline_run_hql.sh.
-- Variables: none (full refresh of a small reference table).

SET hive.exec.compress.output=true;
SET hive.merge.mapfiles=true;

INSERT OVERWRITE TABLE synth_stage.products_stg
SELECT TRIM(p.product_code)                                  AS product_code,
       TRIM(p.product_name)                                  AS product_name,
       UPPER(TRIM(p.product_family))                         AS product_family,
       CAST(p.interest_rate AS DECIMAL(9,4))                 AS interest_rate,
       CAST(p.annual_fee AS DECIMAL(18,2))                   AS annual_fee,
       CAST(TO_DATE(p.launch_date) AS DATE)                  AS launch_date,
       CASE WHEN UPPER(p.is_active) IN ('Y', 'YES', 'TRUE', '1') THEN true ELSE false END AS is_active
FROM synth_raw.products_raw p
WHERE p.product_code IS NOT NULL
  AND p.product_code <> '';
