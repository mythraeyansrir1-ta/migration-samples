-- =====================================================================================================
-- stg_returns_load.hql                                                     ** LEGACY HIVE PATH **
--
-- Hive staging of the daily RETURNS drop: synth_raw.returns_raw -> synth_stage.stg_returns.
--
-- Primary path is engineering/staging/stage_returns.py (StageReturnsJob). This file is still wired into
-- oozie wf_stage_core_daily behind the ${useLegacyHiveStaging} decision (true for the R04 stores until
-- their returns kiosks are upgraded, see RDE-1866) and is the DR fallback.
--
-- Older kiosks and the e-commerce returns portal send free-text or short reason codes ("DMG", "too small",
-- "Arrived late", "NO RCPT"). Mapping them to the nine standard return_reason_cd values is done by a Python
-- streaming script (Hive TRANSFORM) shared with the returns team, because the keyword list changes every
-- quarter and they maintain it without a deployment of this repo:
--     /apps/synthmart/scripts/normalize_return_reason.py   (owned by Returns Analytics)
-- Input to the script, tab separated: return_id, raw reason, channel, condition_cd
-- Output, tab separated:             return_id, return_reason_cd, match_rule
-- Codes it cannot map come back as OTHER with match_rule 'fallback'.
-- python3 resolves to the Anaconda parcel interpreter on the worker nodes.
--
-- Source  : synth_raw.returns_raw   TEXTFILE '|' with header, partition ingest_dt, all STRING
-- Target  : synth_stage.stg_returns managed parquet, partition return_dt (dynamic)
-- Rejects : delimited files under reject_dir
--
-- Late arrivals: return_dt partitions up to late_window_days back are merged (rows staged by earlier drops
-- are read back and re-written with the new ones). Older rows are rejected as OUTSIDE_LATE_WINDOW.
--
-- Parameters (hivevar):
--   business_dt      : business date being processed, YYYY-MM-DD
--   ingest_dt        : raw partition to stage, YYYY-MM-DD
--   late_window_days : days back late returns are merged (7)
--   reject_dir       : HDFS directory for rejects, e.g. /data/synthmart/reject/returns/20240115/hive_legacy
--   scripts_dir      : HDFS directory holding normalize_return_reason.py, e.g. hdfs://nameservice1/apps/synthmart/scripts
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar business_dt=2024-01-15 --hivevar ingest_dt=2024-01-15 \
--       --hivevar late_window_days=7 --hivevar reject_dir=/data/synthmart/reject/returns/20240115/hive_legacy \
--       --hivevar scripts_dir=hdfs://nameservice1/apps/synthmart/scripts -f sql/staging/stg_returns_load.hql
--
-- Change history:
--   2019-04-15  RDE-140   KM   initial version (reason codes mapped with a 40-line CASE)
--   2020-02-04  RDE-560   RB   CASE replaced by normalize_return_reason.py via TRANSFORM
--   2020-08-11  RDE-911   JT   late-arrival merge
--   2021-10-19  RDE-1388  MO   ecom returns: original_order_id, channel WEB/APP
--   2022-02-08  RDE-1544  AS   Spark job primary, file kept for useLegacyHiveStaging and DR
--   2023-04-11  RDE-1866  LC   restock_flag derived from condition when the kiosk leaves it blank
-- =====================================================================================================

ADD FILE ${hivevar:scripts_dir}/normalize_return_reason.py;

SET hive.execution.engine=mr;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=100;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET mapreduce.map.memory.mb=3072;
SET mapreduce.reduce.memory.mb=4096;
-- the streaming script is slow on free text, give reducers room before the task timeout kicks in
SET mapreduce.task.timeout=1800000;
SET hive.script.recordreader=org.apache.hadoop.hive.ql.exec.TextRecordReader;
SET stream.stderr.reporter.enabled=true;


-- -----------------------------------------------------------------------------------------------------
-- 1. Parse the raw drop.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_returns_parsed STORED AS ORC AS
SELECT
    upper(trim(r.return_id))                                         AS return_id,
    CASE WHEN upper(trim(r.original_txn_id)) RLIKE '^TS[0-9]{4}[0-9]{8}[0-9]{5}$'
         THEN upper(trim(r.original_txn_id)) END                     AS original_txn_id,
    CASE WHEN upper(trim(r.original_order_id)) RLIKE '^W[0-9]{10}$'
         THEN upper(trim(r.original_order_id)) END                   AS original_order_id,
    upper(trim(r.store_id))                                          AS store_id,
    upper(trim(r.sku_id))                                            AS sku_id,
    CAST(trim(r.return_qty) AS INT)                                  AS return_qty,
    CAST(regexp_replace(trim(r.refund_amt), '[$, ]', '') AS DECIMAL(18,2)) AS refund_amt,
    -- tabs and newlines would break the streaming protocol
    regexp_replace(trim(coalesce(r.return_reason_cd, '')), '[\t\r\n]+', ' ') AS reason_raw,
    CAST(from_unixtime(unix_timestamp(regexp_replace(trim(r.return_ts), 'T', ' '), 'yyyy-MM-dd HH:mm:ss'))
         AS TIMESTAMP)                                               AS return_ts,
    CASE upper(trim(r.channel))
        WHEN 'POS'    THEN 'STORE'
        WHEN 'KIOSK'  THEN 'STORE'
        WHEN 'STORE'  THEN 'STORE'
        WHEN 'ECOM'   THEN 'WEB'
        WHEN 'WEB'    THEN 'WEB'
        WHEN 'MOBILE' THEN 'APP'
        WHEN 'APP'    THEN 'APP'
        ELSE upper(trim(r.channel))
    END                                                              AS channel,
    CASE upper(trim(r.condition_cd))
        WHEN 'N'       THEN 'NEW'
        WHEN 'O'       THEN 'OPENED'
        WHEN 'D'       THEN 'DAMAGED'
        WHEN 'UNOPENED' THEN 'NEW'
        ELSE upper(trim(r.condition_cd))
    END                                                              AS condition_cd,
    upper(trim(coalesce(r.restock_flag, '')))                        AS restock_flag_raw,
    r.ingest_dt                                                      AS ingest_dt
FROM synth_raw.returns_raw r
WHERE r.ingest_dt = '${hivevar:ingest_dt}'
  AND coalesce(upper(trim(r.return_id)), '') <> 'RETURN_ID';


-- -----------------------------------------------------------------------------------------------------
-- 2. Reason normalisation through the streaming script. DISTRIBUTE BY puts the script on the reducers so
--    a handful of script processes handle the whole drop instead of one per input split.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_returns_reason STORED AS ORC AS
SELECT TRANSFORM (s.return_id, s.reason_raw, s.channel, s.condition_cd)
       USING 'python3 normalize_return_reason.py'
       AS (return_id STRING, return_reason_cd STRING, match_rule STRING)
FROM (
    SELECT p.return_id, p.reason_raw, coalesce(p.channel, '') AS channel, coalesce(p.condition_cd, '') AS condition_cd
    FROM tmp_returns_parsed p
    WHERE p.return_id IS NOT NULL
    DISTRIBUTE BY p.return_id
) s;


-- -----------------------------------------------------------------------------------------------------
-- 3. Join the normalised reason back, derive restock_flag and return_dt, classify rejects.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_returns_checked STORED AS ORC AS
SELECT
    c.*,
    CASE
        WHEN c.return_id IS NULL OR NOT (c.return_id RLIKE '^RTN[0-9]{9}$')                THEN 'BAD_RETURN_ID'
        WHEN c.store_id IS NULL OR NOT (c.store_id RLIKE '^S[0-9]{4}$')                   THEN 'BAD_STORE_ID'
        WHEN c.sku_id IS NULL OR NOT (c.sku_id RLIKE '^SKU[0-9]{7}$')                     THEN 'BAD_SKU'
        WHEN c.return_qty IS NULL OR c.return_qty <= 0                                    THEN 'BAD_RETURN_QTY'
        WHEN c.refund_amt IS NULL OR c.refund_amt < 0                                     THEN 'BAD_REFUND_AMT'
        WHEN c.return_ts IS NULL                                                          THEN 'BAD_RETURN_TS'
        WHEN c.channel NOT IN ('STORE', 'WEB', 'APP')                                     THEN 'BAD_CHANNEL'
        WHEN c.channel = 'STORE' AND c.original_txn_id IS NULL
             AND c.return_reason_cd <> 'NO_RECEIPT'                                       THEN 'MISSING_ORIGINAL_TXN'
        WHEN c.channel IN ('WEB', 'APP') AND c.original_order_id IS NULL                  THEN 'MISSING_ORIGINAL_ORDER'
        WHEN c.condition_cd NOT IN ('NEW', 'OPENED', 'DAMAGED')                           THEN 'BAD_CONDITION'
        WHEN c.return_dt > '${hivevar:business_dt}'                                       THEN 'FUTURE_RETURN_DATE'
        WHEN c.return_dt < date_sub('${hivevar:business_dt}', ${hivevar:late_window_days}) THEN 'OUTSIDE_LATE_WINDOW'
        ELSE NULL
    END                                                              AS reject_reason
FROM (
    SELECT
        p.return_id,
        p.original_txn_id,
        p.original_order_id,
        p.store_id,
        p.sku_id,
        p.return_qty,
        p.refund_amt,
        CASE
            WHEN n.return_reason_cd IN ('DAMAGED', 'DEFECTIVE', 'NOT_AS_DESCRIBED', 'WRONG_SIZE', 'WRONG_ITEM',
                                        'LATE_DELIVERY', 'CHANGED_MIND', 'NO_RECEIPT', 'OTHER')
                THEN n.return_reason_cd
            ELSE 'OTHER'
        END                                                          AS return_reason_cd,
        coalesce(n.match_rule, 'script_missing')                     AS match_rule,
        p.return_ts,
        p.channel,
        p.condition_cd,
        CASE
            WHEN p.restock_flag_raw IN ('Y', '1', 'T', 'TRUE')  THEN true
            WHEN p.restock_flag_raw IN ('N', '0', 'F', 'FALSE') THEN false
            -- kiosk left it blank: only unopened, undamaged goods go back on the shelf (RDE-1866)
            ELSE (p.condition_cd = 'NEW')
        END                                                          AS restock_flag,
        p.ingest_dt,
        date_format(p.return_ts, 'yyyy-MM-dd')                       AS return_dt
    FROM tmp_returns_parsed p
    LEFT OUTER JOIN tmp_returns_reason n
      ON (p.return_id = n.return_id)
) c;


-- -----------------------------------------------------------------------------------------------------
-- 4. Merge with already staged rows of the affected return dates, one row per return_id, multi-insert of
--    staged rows and rejects.
-- -----------------------------------------------------------------------------------------------------
FROM (
    SELECT
        u.*,
        ROW_NUMBER() OVER (
            PARTITION BY u.return_id
            ORDER BY CASE WHEN u.reject_reason IS NULL THEN 0 ELSE 1 END,
                     u.is_new DESC,
                     u.return_ts DESC
        )                                                            AS keep_rank
    FROM (
        SELECT
            n.return_id, n.original_txn_id, n.original_order_id, n.store_id, n.sku_id, n.return_qty,
            n.refund_amt, n.return_reason_cd, n.return_ts, n.channel, n.condition_cd, n.restock_flag,
            n.ingest_dt,
            CAST(NULL AS TIMESTAMP)                                  AS prior_load_ts,
            n.return_dt,
            n.reject_reason,
            n.match_rule,
            1                                                        AS is_new
        FROM tmp_returns_checked n

        UNION ALL

        SELECT
            e.return_id, e.original_txn_id, e.original_order_id, e.store_id, e.sku_id, e.return_qty,
            e.refund_amt, e.return_reason_cd, e.return_ts, e.channel, e.condition_cd, e.restock_flag,
            e.ingest_dt,
            e.load_ts                                                AS prior_load_ts,
            e.return_dt,
            CAST(NULL AS STRING)                                     AS reject_reason,
            'staged'                                                 AS match_rule,
            0                                                        AS is_new
        FROM synth_stage.stg_returns e
        LEFT SEMI JOIN (
            SELECT DISTINCT k.return_dt FROM tmp_returns_checked k WHERE k.reject_reason IS NULL
        ) affected
          ON (e.return_dt = affected.return_dt)
        WHERE e.return_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
          AND e.return_dt <= '${hivevar:business_dt}'
          AND e.ingest_dt <> '${hivevar:ingest_dt}'
    ) u
) m
INSERT OVERWRITE TABLE synth_stage.stg_returns PARTITION (return_dt)
SELECT
    m.return_id,
    m.original_txn_id,
    m.original_order_id,
    m.store_id,
    m.sku_id,
    m.return_qty,
    m.refund_amt,
    m.return_reason_cd,
    m.return_ts,
    m.channel,
    m.condition_cd,
    m.restock_flag,
    m.ingest_dt,
    coalesce(m.prior_load_ts, current_timestamp())                   AS load_ts,
    m.return_dt
WHERE m.reject_reason IS NULL
  AND m.keep_rank = 1
INSERT OVERWRITE DIRECTORY '${hivevar:reject_dir}'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '|' NULL DEFINED AS ''
SELECT
    m.reject_reason,
    m.return_id,
    m.original_txn_id,
    m.original_order_id,
    m.store_id,
    m.sku_id,
    m.return_qty,
    m.refund_amt,
    m.return_reason_cd,
    m.return_ts,
    m.channel,
    m.ingest_dt
WHERE m.is_new = 1
  AND m.reject_reason IS NOT NULL;


-- -----------------------------------------------------------------------------------------------------
-- 5. Reason mapping quality for this drop. Returns Analytics reviews 'fallback' rows weekly and extends
--    the keyword list in normalize_return_reason.py.
-- -----------------------------------------------------------------------------------------------------
SELECT
    q.match_rule,
    q.return_reason_cd,
    count(*)                                                         AS return_cnt,
    sum(q.refund_amt)                                                AS refund_amt,
    sum(CASE WHEN q.reject_reason IS NOT NULL THEN 1 ELSE 0 END)     AS rejected_cnt,
    min(q.return_id)                                                 AS sample_return_id
FROM tmp_returns_checked q
GROUP BY q.match_rule, q.return_reason_cd
ORDER BY return_cnt DESC;


DROP TABLE IF EXISTS tmp_returns_checked;
DROP TABLE IF EXISTS tmp_returns_reason;
DROP TABLE IF EXISTS tmp_returns_parsed;
