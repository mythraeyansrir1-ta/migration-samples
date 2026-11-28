-- =====================================================================================================
-- stg_price_history_load.hql
--
-- Stages one daily PRICE_CHANGES drop (synth_raw.price_history_raw) into synth_stage.stg_price_history.
--
-- Primary load path. Executed by engineering/staging/stage_sql_driven.py (StagePriceHistoryJob) through
-- common.sql_runner.SqlRunner, and by the DR runbook through scripts/beeline_runner.sh. Every statement
-- therefore has to parse in Spark SQL 2.4 and in Hive 2.1: no temporary tables, no non-equi joins, no
-- NULLIF (Hive 2.2+), regexes written with character classes instead of backslash escapes.
--
-- Source  : synth_raw.price_history_raw    TEXTFILE ',' with header, partition ingest_dt, all STRING
-- Target  : synth_stage.stg_price_history  managed parquet, partition ingest_dt (static overwrite)
-- Grain   : one row per sku_id x store_id x price_type x effective_start_date
-- Volume  : 40k-120k rows on a normal day, 3-4M rows after the annual price review (February)
--
-- Parameters (hivevar):
--   business_dt : business date the price file belongs to, YYYY-MM-DD
--   ingest_dt   : raw partition to stage, YYYY-MM-DD (the merch desk drop lands the morning after)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar business_dt=2024-01-15 --hivevar ingest_dt=2024-01-15 \
--           -f sql/staging/stg_price_history_load.hql
--
-- Business rules (agreed with Merchandising Systems, RDE-1187):
--   * store_id ALL means a chain-wide price. Files produced before the 2021 PIM upgrade used '*' or an
--     empty store column for the same thing.
--   * price_type codes REG / MD / CLR from the old PIM map to REGULAR / MARKDOWN / CLEARANCE.
--   * an open-ended price has no end date and is closed with 9999-12-31.
--   * the vendor occasionally sends overlapping ranges for one sku/store/price_type inside a file. The
--     earlier range is clamped to end the day before the next one starts (the later change wins).
--     Overlaps against ranges staged on earlier days are resolved by core/price_promo_bridge.py, which
--     always takes the most recent change_ts per day.
--   * future-dated changes are accepted up to 400 days ahead, anything later is a keying error.
--   * the same change re-sent inside one file collapses to the latest change_ts.
--
-- The last statement returns the reject profile (reject_reason, row_cnt, sample_sku). The Spark job logs
-- it as metrics and fails the run when more than feeds.price_history.max_reject_pct of the rows are rejected.
--
-- Change history:
--   2019-07-02  RDE-214   KM   initial Hive version (hive CLI, MR)
--   2020-03-18  RDE-655   JT   chain-wide '*' and blank store ids normalised to ALL
--   2021-05-11  RDE-1187  KM   overlap clamping with LEAD() instead of the self-join, PIM code mapping
--   2022-02-08  RDE-1544  AS   SqlRunner (Spark) becomes the primary path, beeline kept for DR
--   2023-09-26  RDE-2077  PN   MM/dd/yyyy dates from the Canadian price desk, 400-day future cap
--   2024-01-09  RDE-2266  PN   reject profile returned as the last result set for job metrics
-- =====================================================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.auto.convert.join=true;
SET mapreduce.job.queuename=root.synthmart.etl;


-- -----------------------------------------------------------------------------------------------------
-- 1. Parse, normalise, validate, de-duplicate and clamp overlaps, then overwrite the ingest partition.
-- -----------------------------------------------------------------------------------------------------
WITH raw_src AS (
    SELECT
        upper(trim(r.sku_id))                                        AS sku_id,
        upper(trim(coalesce(r.store_id, '')))                        AS store_id_raw,
        upper(trim(r.price_type))                                    AS price_type_raw,
        trim(regexp_replace(r.price, '[$, ]', ''))                   AS price_raw,
        trim(r.effective_start_date)                                 AS start_raw,
        trim(coalesce(r.effective_end_date, ''))                     AS end_raw,
        trim(r.change_reason)                                        AS change_reason_raw,
        regexp_replace(trim(r.change_ts), 'T', ' ')                  AS change_ts_raw
    FROM synth_raw.price_history_raw r
    WHERE r.ingest_dt = '${hivevar:ingest_dt}'
      -- concatenated part files repeat the header line, skip.header.line.count only drops the first one
      AND coalesce(upper(trim(r.sku_id)), '') <> 'SKU_ID'
),

typed AS (
    SELECT
        s.sku_id,
        CASE
            WHEN s.store_id_raw IN ('ALL', '*', '') THEN 'ALL'
            ELSE s.store_id_raw
        END                                                          AS store_id,
        CASE s.price_type_raw
            WHEN 'REG' THEN 'REGULAR'
            WHEN 'MD'  THEN 'MARKDOWN'
            WHEN 'CLR' THEN 'CLEARANCE'
            ELSE s.price_type_raw
        END                                                          AS price_type,
        CAST(s.price_raw AS DECIMAL(18,2))                           AS price,
        CASE
            WHEN s.start_raw RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN CAST(s.start_raw AS DATE)
            WHEN s.start_raw RLIKE '^[0-9]{8}$'
                THEN CAST(from_unixtime(unix_timestamp(s.start_raw, 'yyyyMMdd'), 'yyyy-MM-dd') AS DATE)
            WHEN s.start_raw RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN CAST(from_unixtime(unix_timestamp(s.start_raw, 'MM/dd/yyyy'), 'yyyy-MM-dd') AS DATE)
        END                                                          AS effective_start_date,
        CASE
            WHEN s.end_raw IN ('', '99991231', '12/31/9999', 'NULL') THEN CAST('9999-12-31' AS DATE)
            WHEN s.end_raw RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN CAST(s.end_raw AS DATE)
            WHEN s.end_raw RLIKE '^[0-9]{8}$'
                THEN CAST(from_unixtime(unix_timestamp(s.end_raw, 'yyyyMMdd'), 'yyyy-MM-dd') AS DATE)
            WHEN s.end_raw RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN CAST(from_unixtime(unix_timestamp(s.end_raw, 'MM/dd/yyyy'), 'yyyy-MM-dd') AS DATE)
        END                                                          AS effective_end_date,
        CASE WHEN s.change_reason_raw = '' THEN NULL ELSE upper(s.change_reason_raw) END
                                                                     AS change_reason,
        CAST(from_unixtime(unix_timestamp(s.change_ts_raw, 'yyyy-MM-dd HH:mm:ss')) AS TIMESTAMP)
                                                                     AS change_ts
    FROM raw_src s
),

validated AS (
    SELECT
        t.*,
        CASE
            WHEN t.sku_id IS NULL OR NOT (t.sku_id RLIKE '^SKU[0-9]{7}$')            THEN 'BAD_SKU'
            WHEN NOT (t.store_id = 'ALL' OR t.store_id RLIKE '^S[0-9]{4}$')          THEN 'BAD_STORE'
            WHEN t.price_type NOT IN ('REGULAR', 'MARKDOWN', 'CLEARANCE')            THEN 'BAD_PRICE_TYPE'
            WHEN t.price IS NULL OR t.price <= 0                                    THEN 'BAD_PRICE'
            WHEN t.effective_start_date IS NULL                                     THEN 'BAD_START_DATE'
            WHEN t.effective_end_date IS NULL                                       THEN 'BAD_END_DATE'
            WHEN t.effective_end_date < t.effective_start_date                      THEN 'END_BEFORE_START'
            WHEN t.effective_start_date > date_add('${hivevar:business_dt}', 400)   THEN 'FUTURE_DATED'
            ELSE NULL
        END                                                          AS reject_reason
    FROM typed t
),

deduplicated AS (
    SELECT
        v.sku_id, v.store_id, v.price_type, v.price, v.effective_start_date, v.effective_end_date,
        v.change_reason, v.change_ts,
        ROW_NUMBER() OVER (
            PARTITION BY v.sku_id, v.store_id, v.price_type, v.effective_start_date
            ORDER BY v.change_ts DESC, v.effective_end_date DESC, v.price DESC
        )                                                            AS dup_rank
    FROM validated v
    WHERE v.reject_reason IS NULL
),

sequenced AS (
    SELECT
        d.sku_id, d.store_id, d.price_type, d.price, d.effective_start_date, d.effective_end_date,
        d.change_reason, d.change_ts,
        LEAD(d.effective_start_date) OVER (
            PARTITION BY d.sku_id, d.store_id, d.price_type
            ORDER BY d.effective_start_date
        )                                                            AS next_start_date
    FROM deduplicated d
    WHERE d.dup_rank = 1
)

INSERT OVERWRITE TABLE synth_stage.stg_price_history PARTITION (ingest_dt = '${hivevar:ingest_dt}')
SELECT
    q.sku_id,
    q.store_id,
    q.price_type,
    q.price,
    q.effective_start_date,
    CASE
        WHEN q.next_start_date IS NOT NULL AND q.effective_end_date >= q.next_start_date
            THEN CAST(date_sub(q.next_start_date, 1) AS DATE)
        ELSE q.effective_end_date
    END                                                              AS effective_end_date,
    q.change_reason,
    q.change_ts,
    (q.store_id = 'ALL')                                             AS is_chain_wide,
    current_timestamp()                                              AS load_ts
FROM sequenced q
-- sorted by sku so price_promo_bridge's sku predicates skip parquet row groups
DISTRIBUTE BY q.sku_id
SORT BY q.sku_id, q.store_id, q.price_type, q.effective_start_date;


-- -----------------------------------------------------------------------------------------------------
-- 2. Loaded-partition summary (printed by beeline, ignored by the Spark job).
-- -----------------------------------------------------------------------------------------------------
SELECT
    h.price_type,
    h.is_chain_wide,
    count(*)                                                         AS row_cnt,
    count(DISTINCT h.sku_id)                                         AS sku_cnt,
    min(h.effective_start_date)                                      AS min_start_date,
    max(h.effective_start_date)                                      AS max_start_date,
    sum(CASE WHEN h.effective_end_date = CAST('9999-12-31' AS DATE) THEN 1 ELSE 0 END)
                                                                     AS open_ended_cnt,
    sum(CASE WHEN h.effective_start_date > CAST('${hivevar:business_dt}' AS DATE) THEN 1 ELSE 0 END)
                                                                     AS future_dated_cnt
FROM synth_stage.stg_price_history h
WHERE h.ingest_dt = '${hivevar:ingest_dt}'
GROUP BY h.price_type, h.is_chain_wide;


-- -----------------------------------------------------------------------------------------------------
-- 3. Reject profile over the raw partition. Parsing repeats step 1 on purpose - keep the two in sync.
--    DUPLICATE_IN_FILE counts the extra copies collapsed by the ROW_NUMBER above.
-- -----------------------------------------------------------------------------------------------------
WITH profile_src AS (
    SELECT
        upper(trim(r.sku_id))                                        AS sku_id,
        CASE
            WHEN upper(trim(coalesce(r.store_id, ''))) IN ('ALL', '*', '') THEN 'ALL'
            ELSE upper(trim(r.store_id))
        END                                                          AS store_id,
        CASE upper(trim(r.price_type))
            WHEN 'REG' THEN 'REGULAR'
            WHEN 'MD'  THEN 'MARKDOWN'
            WHEN 'CLR' THEN 'CLEARANCE'
            ELSE upper(trim(r.price_type))
        END                                                          AS price_type,
        CAST(trim(regexp_replace(r.price, '[$, ]', '')) AS DECIMAL(18,2)) AS price,
        trim(r.effective_start_date)                                 AS start_raw,
        trim(coalesce(r.effective_end_date, ''))                     AS end_raw
    FROM synth_raw.price_history_raw r
    WHERE r.ingest_dt = '${hivevar:ingest_dt}'
      AND coalesce(upper(trim(r.sku_id)), '') <> 'SKU_ID'
),

profile_typed AS (
    SELECT
        p.sku_id, p.store_id, p.price_type, p.price,
        CASE
            WHEN p.start_raw RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN CAST(p.start_raw AS DATE)
            WHEN p.start_raw RLIKE '^[0-9]{8}$'
                THEN CAST(from_unixtime(unix_timestamp(p.start_raw, 'yyyyMMdd'), 'yyyy-MM-dd') AS DATE)
            WHEN p.start_raw RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN CAST(from_unixtime(unix_timestamp(p.start_raw, 'MM/dd/yyyy'), 'yyyy-MM-dd') AS DATE)
        END                                                          AS start_dt,
        CASE
            WHEN p.end_raw IN ('', '99991231', '12/31/9999', 'NULL') THEN CAST('9999-12-31' AS DATE)
            WHEN p.end_raw RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN CAST(p.end_raw AS DATE)
            WHEN p.end_raw RLIKE '^[0-9]{8}$'
                THEN CAST(from_unixtime(unix_timestamp(p.end_raw, 'yyyyMMdd'), 'yyyy-MM-dd') AS DATE)
            WHEN p.end_raw RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
                THEN CAST(from_unixtime(unix_timestamp(p.end_raw, 'MM/dd/yyyy'), 'yyyy-MM-dd') AS DATE)
        END                                                          AS end_dt
    FROM profile_src p
),

profile_ranked AS (
    SELECT
        k.*,
        ROW_NUMBER() OVER (PARTITION BY k.sku_id, k.store_id, k.price_type, k.start_dt
                           ORDER BY k.end_dt DESC)                   AS copy_nbr
    FROM profile_typed k
),

profile_flagged AS (
    SELECT
        f.sku_id,
        CASE
            WHEN f.sku_id IS NULL OR NOT (f.sku_id RLIKE '^SKU[0-9]{7}$')            THEN 'BAD_SKU'
            WHEN NOT (f.store_id = 'ALL' OR f.store_id RLIKE '^S[0-9]{4}$')          THEN 'BAD_STORE'
            WHEN f.price_type NOT IN ('REGULAR', 'MARKDOWN', 'CLEARANCE')            THEN 'BAD_PRICE_TYPE'
            WHEN f.price IS NULL OR f.price <= 0                                    THEN 'BAD_PRICE'
            WHEN f.start_dt IS NULL                                                 THEN 'BAD_START_DATE'
            WHEN f.end_dt IS NULL                                                   THEN 'BAD_END_DATE'
            WHEN f.end_dt < f.start_dt                                              THEN 'END_BEFORE_START'
            WHEN f.start_dt > date_add('${hivevar:business_dt}', 400)               THEN 'FUTURE_DATED'
            WHEN f.copy_nbr > 1                                                     THEN 'DUPLICATE_IN_FILE'
            ELSE 'LOADED'
        END                                                          AS reject_reason
    FROM profile_ranked f
)

SELECT
    g.reject_reason,
    count(*)                                                         AS row_cnt,
    min(g.sku_id)                                                    AS sample_sku
FROM profile_flagged g
GROUP BY g.reject_reason;
