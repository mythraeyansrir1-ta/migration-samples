-- Duplicate-key check for staged accounts.
-- The raw files for this feed live under /data/landing/accounts on HDFS and are
-- archived to /data/landing/_archive/accounts; this check only reads the staged table.
-- Variables: ${hivevar:run_date}

SELECT account_id,
       dup_count,
       first_seen_hash,
       last_seen_hash
FROM (
    SELECT a.account_id,
           COUNT(*) OVER (PARTITION BY a.account_id)                                  AS dup_count,
           FIRST_VALUE(a.record_hash) OVER (PARTITION BY a.account_id ORDER BY a.ingest_ts) AS first_seen_hash,
           LAST_VALUE(a.record_hash) OVER (PARTITION BY a.account_id ORDER BY a.ingest_ts
                                           ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_seen_hash,
           ROW_NUMBER() OVER (PARTITION BY a.account_id ORDER BY a.ingest_ts DESC)    AS rn
    FROM synth_stage.accounts_stg a
    WHERE a.load_date = '${hivevar:run_date}'
) d
WHERE dup_count > 1
  AND rn = 1
ORDER BY dup_count DESC
LIMIT 500;

-- Companion check: customers sharing a masked e-mail within one region
-- (STRUCT field access on address).
SELECT c.email_masked,
       c.address.region                    AS region,
       c.address.country                   AS country,
       COUNT(DISTINCT c.customer_id)       AS customers,
       COLLECT_SET(c.segment)              AS segments
FROM synth_stage.customers_stg c
WHERE c.load_date = '${hivevar:run_date}'
  AND c.email_masked IS NOT NULL
GROUP BY c.email_masked, c.address.region, c.address.country
HAVING COUNT(DISTINCT c.customer_id) > 1;
