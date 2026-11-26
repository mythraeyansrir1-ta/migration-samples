-- Stage FX rates for a window of load dates using dynamic partitioning.
-- Variables: ${hivevar:start_date}, ${hivevar:run_date}

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions.pernode=500;

INSERT OVERWRITE TABLE synth_stage.fx_rates_stg PARTITION (load_date)
SELECT CAST(TO_DATE(r.rate_date) AS DATE)       AS rate_date,
       UPPER(r.from_currency)                   AS from_currency,
       UPPER(r.to_currency)                     AS to_currency,
       CAST(r.rate AS DECIMAL(18,8))            AS rate,
       r.load_date
FROM synth_raw.fx_rates_raw r
WHERE r.load_date BETWEEN '${hivevar:start_date}' AND '${hivevar:run_date}'
  AND CAST(r.rate AS DOUBLE) > 0
DISTRIBUTE BY r.load_date;
