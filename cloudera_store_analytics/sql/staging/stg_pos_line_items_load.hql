-- =====================================================================================================
-- stg_pos_line_items_load.hql                                              ** LEGACY / DR PATH **
--
-- Hive-only staging of POS line items: synth_raw.pos_line_items_raw -> synth_stage.stg_pos_line_items.
--
-- Primary path: engineering/staging/stage_pos_line_items.py (StagePosLineItemsJob). This file is the DR
-- fallback run by scripts/hive_cli_legacy_runner.sh right after stg_pos_transactions_load.hql, because the
-- orphan check below reads the staged headers. The rules duplicate cleanse_line_items / validate_line_math /
-- normalize_upc in the Spark job - change both or neither (RDE-1720).
--
-- Source  : synth_raw.pos_line_items_raw   TEXTFILE '|' with header, partition ingest_dt, all STRING
--           synth_stage.stg_pos_transactions (headers, orphan check)
-- Target  : synth_stage.stg_pos_line_items managed parquet, partition business_dt (dynamic)
-- Rejects : delimited files under reject_dir
--
-- Line rules:
--   * UPC: digits only, EAN-13 with a leading 0 becomes UPC-A, 8-11 digit codes from the scale labels are
--     left padded to 12 digits. Anything else is staged as NULL (the sku is still valid).
--   * weighed produce arrives with a decimal quantity (1.235). Lines are staged as qty 1 at the extended
--     price because stg_pos_line_items.qty is an INT (decision RDE-415, same as the Spark job).
--   * line math: |qty x unit_price - ext_price| may differ by 1 cent per unit plus 2 cents.
--   * negative quantities are returns even when the register forgot the return flag.
--   * a line whose txn_id has no staged header inside the late window is an ORPHAN_LINE.
--
-- Parameters (hivevar):
--   business_dt      : business date being processed, YYYY-MM-DD
--   ingest_dt        : raw partition to stage, YYYY-MM-DD
--   late_window_days : days back late lines are merged into their business_dt partition (7)
--   reject_dir       : HDFS directory for rejected lines, e.g. /data/synthmart/reject/pos_line_items/20240115/hive_dr
--
-- Usage:
--   scripts/hive_cli_legacy_runner.sh staging/stg_pos_line_items_load.hql \
--       business_dt=2024-01-15 ingest_dt=2024-01-15 late_window_days=7 \
--       reject_dir=/data/synthmart/reject/pos_line_items/20240115/hive_dr
--
-- Change history:
--   2019-03-04  RDE-103   KM   initial version
--   2019-05-21  RDE-415   KM   weighed items staged as qty 1
--   2020-08-11  RDE-911   JT   late-arrival merge (same approach as the header load)
--   2021-02-23  RDE-1094  JT   rejects through INSERT OVERWRITE DIRECTORY, orphan check against staged headers
--   2022-02-08  RDE-1544  AS   demoted to DR path
--   2022-09-13  RDE-1777  LC   EAN-13 to UPC-A conversion, scale label padding
-- =====================================================================================================

SET hive.execution.engine=mr;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=100;
SET hive.exec.max.dynamic.partitions.pernode=100;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET hive.exec.parallel=true;
SET mapreduce.map.memory.mb=4096;
SET mapreduce.map.java.opts=-Xmx3276m;
SET mapreduce.reduce.memory.mb=8192;
SET mapreduce.reduce.java.opts=-Xmx6553m;
SET hive.auto.convert.join=true;
SET hive.auto.convert.join.noconditionaltask.size=134217728;
SET hive.merge.mapredfiles=true;
SET hive.merge.smallfiles.avgsize=134217728;


-- -----------------------------------------------------------------------------------------------------
-- 1. Parse the raw drop.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_pos_line_parsed STORED AS ORC AS
SELECT
    x.txn_id,
    x.line_nbr,
    x.store_id,
    x.business_date_parsed,
    x.sku_id,
    CASE
        WHEN length(x.upc_digits) = 12                                    THEN x.upc_digits
        WHEN length(x.upc_digits) = 13 AND substr(x.upc_digits, 1, 1) = '0' THEN substr(x.upc_digits, 2)
        WHEN length(x.upc_digits) BETWEEN 8 AND 11                        THEN lpad(x.upc_digits, 12, '0')
        ELSE NULL
    END                                                              AS upc,
    CASE WHEN x.is_weighed THEN 1 ELSE CAST(x.qty_raw AS INT) END    AS qty,
    CASE WHEN x.is_weighed THEN x.ext_price ELSE x.unit_price END    AS unit_price,
    x.ext_price,
    x.line_discount_amt,
    x.promo_id,
    x.tax_code,
    x.return_flag_raw,
    x.is_weighed,
    x.ingest_dt
FROM (
    SELECT
        upper(trim(r.txn_id))                                        AS txn_id,
        CAST(trim(r.line_nbr) AS INT)                                AS line_nbr,
        upper(trim(r.store_id))                                      AS store_id,
        CASE
            WHEN trim(r.business_date) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN trim(r.business_date)
            WHEN trim(r.business_date) RLIKE '^[0-9]{8}$'
                THEN from_unixtime(unix_timestamp(trim(r.business_date), 'yyyyMMdd'), 'yyyy-MM-dd')
        END                                                          AS business_date_parsed,
        upper(trim(r.sku_id))                                        AS sku_id,
        regexp_replace(coalesce(r.upc, ''), '[^0-9]', '')            AS upc_digits,
        trim(r.qty)                                                  AS qty_raw,
        (trim(r.qty) RLIKE '^-?[0-9]+[.][0-9]+$')                    AS is_weighed,
        CAST(regexp_replace(trim(r.unit_price), '[$, ]', '') AS DECIMAL(18,2)) AS unit_price,
        CAST(regexp_replace(trim(r.ext_price), '[$, ]', '') AS DECIMAL(18,2))  AS ext_price,
        CAST(regexp_replace(trim(coalesce(r.line_discount_amt, '0')), '[$, ]', '') AS DECIMAL(18,2))
                                                                     AS line_discount_amt,
        CASE WHEN upper(trim(r.promo_id)) RLIKE '^PRM[0-9]{6}$' THEN upper(trim(r.promo_id)) END
                                                                     AS promo_id,
        CASE upper(trim(r.tax_code))
            WHEN 'S'  THEN 'STD'
            WHEN 'F'  THEN 'FOOD'
            WHEN 'E'  THEN 'EXEMPT'
            WHEN 'X'  THEN 'RX'
            WHEN 'STD' THEN 'STD'
            WHEN 'FOOD' THEN 'FOOD'
            WHEN 'EXEMPT' THEN 'EXEMPT'
            WHEN 'RX' THEN 'RX'
            ELSE 'STD'
        END                                                          AS tax_code,
        upper(trim(coalesce(r.return_flag, '')))                     AS return_flag_raw,
        r.ingest_dt                                                  AS ingest_dt
    FROM synth_raw.pos_line_items_raw r
    WHERE r.ingest_dt = '${hivevar:ingest_dt}'
      AND coalesce(upper(trim(r.txn_id)), '') <> 'TXN_ID'
) x;


-- -----------------------------------------------------------------------------------------------------
-- 2. Business date, return flag, orphan check and reject classification.
--    Headers come from the staging table (late window) - the header DR load must have run first.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_pos_line_checked STORED AS ORC AS
SELECT
    c.txn_id,
    c.line_nbr,
    c.store_id,
    c.sku_id,
    c.upc,
    c.qty,
    c.unit_price,
    c.ext_price,
    c.line_discount_amt,
    c.promo_id,
    c.tax_code,
    (c.return_flag_raw IN ('Y', '1', 'T', 'TRUE') OR c.qty < 0)      AS return_flag,
    c.ingest_dt,
    c.business_dt,
    CASE
        WHEN c.txn_id IS NULL OR NOT (c.txn_id RLIKE '^TS[0-9]{4}[0-9]{8}[0-9]{5}$')       THEN 'BAD_TXN_ID'
        WHEN c.line_nbr IS NULL OR c.line_nbr <= 0                                        THEN 'BAD_LINE_NBR'
        WHEN c.store_id IS NULL OR NOT (c.store_id RLIKE '^S[0-9]{4}$')                   THEN 'BAD_STORE_ID'
        WHEN substr(c.txn_id, 2, 5) <> c.store_id                                         THEN 'TXN_STORE_MISMATCH'
        WHEN c.business_dt IS NULL                                                        THEN 'BAD_BUSINESS_DATE'
        WHEN c.business_dt > '${hivevar:business_dt}'                                     THEN 'FUTURE_BUSINESS_DATE'
        WHEN c.business_dt < date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
                                                                                          THEN 'OUTSIDE_LATE_WINDOW'
        WHEN c.sku_id IS NULL OR NOT (c.sku_id RLIKE '^SKU[0-9]{7}$')                     THEN 'BAD_SKU'
        WHEN c.qty IS NULL OR c.qty = 0                                                   THEN 'BAD_QTY'
        WHEN c.unit_price IS NULL OR c.unit_price < 0                                     THEN 'BAD_UNIT_PRICE'
        WHEN c.ext_price IS NULL                                                          THEN 'BAD_EXT_PRICE'
        WHEN NOT c.is_weighed
             AND abs(c.qty * c.unit_price - c.ext_price) > 0.01 * abs(c.qty) + 0.02       THEN 'LINE_MATH'
        WHEN c.line_discount_amt < 0 OR c.line_discount_amt > abs(c.ext_price)            THEN 'BAD_LINE_DISCOUNT'
        WHEN h.txn_id IS NULL                                                             THEN 'ORPHAN_LINE'
        ELSE NULL
    END                                                              AS reject_reason
FROM (
    SELECT
        p.*,
        p.business_date_parsed                                       AS business_dt
    FROM tmp_pos_line_parsed p
) c
LEFT OUTER JOIN (
    SELECT DISTINCT s.txn_id
    FROM synth_stage.stg_pos_transactions s
    WHERE s.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
      AND s.business_dt <= '${hivevar:business_dt}'
) h
  ON (c.txn_id = h.txn_id);


-- -----------------------------------------------------------------------------------------------------
-- 3. Merge with lines already staged for the affected business dates, keep one row per (txn_id, line_nbr),
--    write staged rows and rejects from one scan.
-- -----------------------------------------------------------------------------------------------------
FROM (
    SELECT
        u.*,
        ROW_NUMBER() OVER (
            PARTITION BY u.txn_id, u.line_nbr
            ORDER BY CASE WHEN u.reject_reason IS NULL THEN 0 ELSE 1 END,
                     u.is_new DESC,
                     u.ext_price DESC
        )                                                            AS keep_rank
    FROM (
        SELECT
            n.txn_id, n.line_nbr, n.store_id, n.sku_id, n.upc, n.qty, n.unit_price, n.ext_price,
            n.line_discount_amt, n.promo_id, n.tax_code, n.return_flag, n.ingest_dt,
            CAST(NULL AS TIMESTAMP)                                  AS prior_load_ts,
            n.business_dt,
            n.reject_reason,
            1                                                        AS is_new
        FROM tmp_pos_line_checked n

        UNION ALL

        SELECT
            e.txn_id, e.line_nbr, e.store_id, e.sku_id, e.upc, e.qty, e.unit_price, e.ext_price,
            e.line_discount_amt, e.promo_id, e.tax_code, e.return_flag, e.ingest_dt,
            e.load_ts                                                AS prior_load_ts,
            e.business_dt,
            CAST(NULL AS STRING)                                     AS reject_reason,
            0                                                        AS is_new
        FROM synth_stage.stg_pos_line_items e
        LEFT SEMI JOIN (
            SELECT DISTINCT k.business_dt FROM tmp_pos_line_checked k WHERE k.reject_reason IS NULL
        ) affected
          ON (e.business_dt = affected.business_dt)
        WHERE e.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
          AND e.business_dt <= '${hivevar:business_dt}'
          AND e.ingest_dt <> '${hivevar:ingest_dt}'
    ) u
) m
INSERT OVERWRITE TABLE synth_stage.stg_pos_line_items PARTITION (business_dt)
SELECT
    m.txn_id,
    m.line_nbr,
    m.store_id,
    m.sku_id,
    m.upc,
    m.qty,
    m.unit_price,
    m.ext_price,
    m.line_discount_amt,
    m.promo_id,
    m.tax_code,
    m.return_flag,
    m.ingest_dt,
    coalesce(m.prior_load_ts, current_timestamp())                   AS load_ts,
    m.business_dt
WHERE m.reject_reason IS NULL
  AND m.keep_rank = 1
INSERT OVERWRITE DIRECTORY '${hivevar:reject_dir}'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '|' NULL DEFINED AS ''
SELECT
    m.reject_reason,
    m.txn_id,
    m.line_nbr,
    m.store_id,
    m.business_dt,
    m.sku_id,
    m.upc,
    m.qty,
    m.unit_price,
    m.ext_price,
    m.line_discount_amt,
    m.promo_id,
    m.ingest_dt
WHERE m.is_new = 1
  AND m.reject_reason IS NOT NULL;


-- -----------------------------------------------------------------------------------------------------
-- 4. Header / line reconciliation for the dates touched by the drop. A non-zero amount_gap means the
--    header subtotal and the sum of its lines disagree - usually a header staged without its lines
--    (lines still sitting in the landing area) or lines rejected for LINE_MATH.
-- -----------------------------------------------------------------------------------------------------
SELECT
    hdr.business_dt,
    hdr.header_cnt,
    coalesce(lin.txn_with_lines_cnt, 0)                              AS txn_with_lines_cnt,
    coalesce(lin.line_cnt, 0)                                        AS line_cnt,
    hdr.header_subtotal_amt,
    coalesce(lin.line_net_amt, 0)                                    AS line_net_amt,
    hdr.header_subtotal_amt - coalesce(lin.line_net_amt, 0)          AS amount_gap,
    coalesce(rej.orphan_line_cnt, 0)                                 AS orphan_line_cnt,
    coalesce(rej.rejected_line_cnt, 0)                               AS rejected_line_cnt
FROM (
    SELECT
        t.business_dt,
        count(*)                                                     AS header_cnt,
        sum(CASE WHEN t.txn_type IN ('SALE', 'RETURN') THEN t.subtotal_amt ELSE 0 END) AS header_subtotal_amt
    FROM synth_stage.stg_pos_transactions t
    WHERE t.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
      AND t.business_dt <= '${hivevar:business_dt}'
    GROUP BY t.business_dt
) hdr
LEFT OUTER JOIN (
    SELECT
        l.business_dt,
        count(DISTINCT l.txn_id)                                     AS txn_with_lines_cnt,
        count(*)                                                     AS line_cnt,
        sum(l.ext_price)                                             AS line_net_amt
    FROM synth_stage.stg_pos_line_items l
    WHERE l.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
      AND l.business_dt <= '${hivevar:business_dt}'
    GROUP BY l.business_dt
) lin
  ON (hdr.business_dt = lin.business_dt)
LEFT OUTER JOIN (
    SELECT
        q.business_dt,
        sum(CASE WHEN q.reject_reason = 'ORPHAN_LINE' THEN 1 ELSE 0 END) AS orphan_line_cnt,
        count(*)                                                     AS rejected_line_cnt
    FROM tmp_pos_line_checked q
    WHERE q.reject_reason IS NOT NULL
    GROUP BY q.business_dt
) rej
  ON (hdr.business_dt = rej.business_dt)
ORDER BY hdr.business_dt;


DROP TABLE IF EXISTS tmp_pos_line_checked;
DROP TABLE IF EXISTS tmp_pos_line_parsed;
