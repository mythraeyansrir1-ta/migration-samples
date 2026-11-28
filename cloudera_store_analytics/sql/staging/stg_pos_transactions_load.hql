-- =====================================================================================================
-- stg_pos_transactions_load.hql                                            ** LEGACY / DR PATH **
--
-- Hive-only staging of POS transaction headers: synth_raw.pos_transactions_raw -> synth_stage.stg_pos_transactions.
--
-- The primary path is engineering/staging/stage_pos_transactions.py (StagePosTransactionsJob). This file
-- predates it and is kept for the DR runbook (docs/operations_runbook.md, "Spark unavailable"): when the
-- Spark history server or the YARN heavy queue is down, operations run it with
-- scripts/hive_cli_legacy_runner.sh. The cleansing rules duplicate POS_REJECT_RULES / cleanse_pos_transactions
-- in the Spark job. Any rule change has to be made in both places (RDE-1720 tracks retiring this file).
--
-- Source  : synth_raw.pos_transactions_raw   TEXTFILE '|' with header, partition ingest_dt, all STRING
-- Target  : synth_stage.stg_pos_transactions managed parquet, partition business_dt (dynamic)
-- Rejects : delimited files under reject_dir (same layout as the Spark job's reject files plus reason)
--
-- Late arrivals: a drop can contain transactions for earlier business dates (registers that were offline).
-- Rows up to late_window_days back are merged into their business_dt partition: the rows already staged
-- from other drops are read back and re-written together with the new ones, so the partition overwrite
-- never loses data. Anything older is rejected with OUTSIDE_LATE_WINDOW and replayed by hand
-- (scripts/replay_failed_partitions.py).
--
-- De-duplication: registers re-send transactions after a comms failure. One row per txn_id is kept
-- (the copy with the latest txn_ts, ties go to the copy already staged). dup_count is the number of
-- copies received across all drops (1 = no duplicate), the same convention as flag_duplicates().
--
-- Parameters (hivevar):
--   business_dt      : business date being processed, YYYY-MM-DD
--   ingest_dt        : raw partition to stage, YYYY-MM-DD
--   late_window_days : how many days back late transactions are merged (business.late_arrival_window_days, 7)
--   reject_dir       : HDFS directory for rejected rows, e.g. /data/synthmart/reject/pos_transactions/20240115/hive_dr
--
-- Usage:
--   scripts/hive_cli_legacy_runner.sh staging/stg_pos_transactions_load.hql \
--       business_dt=2024-01-15 ingest_dt=2024-01-15 late_window_days=7 \
--       reject_dir=/data/synthmart/reject/pos_transactions/20240115/hive_dr
--
-- Change history:
--   2019-03-04  RDE-102   KM   initial version (hive CLI)
--   2019-11-19  RDE-377   KM   register firmware 4.x timestamps (yyyyMMddHHmmss), parenthesised negatives
--   2020-08-11  RDE-911   JT   late-arrival merge instead of rejecting every earlier business date
--   2021-02-23  RDE-1094  JT   rejects written with INSERT OVERWRITE DIRECTORY in the same scan
--   2022-02-08  RDE-1544  AS   demoted to DR path, Spark job is primary
--   2023-05-30  RDE-1958  LC   mobile wallet tender codes (APPLE_PAY, GOOGLE_PAY)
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
SET hive.exec.parallel.thread.number=4;
SET mapreduce.map.memory.mb=4096;
SET mapreduce.map.java.opts=-Xmx3276m;
SET mapreduce.reduce.memory.mb=6144;
SET mapreduce.reduce.java.opts=-Xmx4915m;
SET hive.merge.mapredfiles=true;
SET hive.merge.smallfiles.avgsize=134217728;
SET hive.merge.size.per.task=268435456;


-- -----------------------------------------------------------------------------------------------------
-- 1. Parse the raw drop. Everything arrives as STRING from the delimited file.
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_pos_txn_parsed STORED AS ORC AS
SELECT
    upper(trim(r.txn_id))                                            AS txn_id,
    upper(trim(r.store_id))                                          AS store_id,
    CASE
        WHEN upper(trim(r.register_id)) RLIKE '^R[0-9]$'     THEN concat('R0', substr(trim(r.register_id), 2))
        WHEN trim(r.register_id) RLIKE '^[0-9]{1,2}$'        THEN concat('R', lpad(trim(r.register_id), 2, '0'))
        ELSE upper(trim(r.register_id))
    END                                                              AS register_id,
    CASE
        -- register firmware 4.x writes compact timestamps
        WHEN trim(r.txn_ts) RLIKE '^[0-9]{14}$'
            THEN CAST(from_unixtime(unix_timestamp(trim(r.txn_ts), 'yyyyMMddHHmmss')) AS TIMESTAMP)
        ELSE CAST(from_unixtime(unix_timestamp(regexp_replace(trim(r.txn_ts), 'T', ' '), 'yyyy-MM-dd HH:mm:ss'))
                  AS TIMESTAMP)
    END                                                              AS txn_ts,
    CASE
        WHEN trim(r.business_date) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN trim(r.business_date)
        WHEN trim(r.business_date) RLIKE '^[0-9]{8}$'
            THEN from_unixtime(unix_timestamp(trim(r.business_date), 'yyyyMMdd'), 'yyyy-MM-dd')
    END                                                              AS business_date_parsed,
    CASE WHEN upper(trim(r.cashier_id)) RLIKE '^E[0-9]{6}$' THEN upper(trim(r.cashier_id)) END
                                                                     AS cashier_id,
    -- blank, 'NONE' and the '0' placeholder from old card readers all mean "no loyalty card"
    CASE WHEN upper(trim(r.loyalty_id)) RLIKE '^L[0-9]{9}$' THEN upper(trim(r.loyalty_id)) END
                                                                     AS loyalty_id,
    CASE upper(trim(r.txn_type))
        WHEN 'S'      THEN 'SALE'
        WHEN 'R'      THEN 'RETURN'
        WHEN 'V'      THEN 'VOID'
        WHEN 'N'      THEN 'NO_SALE'
        WHEN 'NOSALE' THEN 'NO_SALE'
        ELSE upper(trim(r.txn_type))
    END                                                              AS txn_type,
    CASE upper(trim(r.tender_type))
        WHEN ''           THEN NULL
        WHEN 'CA'         THEN 'CASH'
        WHEN 'CC'         THEN 'CREDIT'
        WHEN 'DC'         THEN 'DEBIT'
        WHEN 'GC'         THEN 'GIFT_CARD'
        WHEN 'MW'         THEN 'MOBILE_WALLET'
        WHEN 'APPLE_PAY'  THEN 'MOBILE_WALLET'
        WHEN 'GOOGLE_PAY' THEN 'MOBILE_WALLET'
        WHEN 'SC'         THEN 'STORE_CREDIT'
        ELSE upper(trim(r.tender_type))
    END                                                              AS tender_type,
    CAST(trim(r.item_count) AS INT)                                  AS item_count,
    -- old firmware prints negatives in accounting style: (12.50)
    CAST(CASE WHEN trim(r.subtotal_amt) RLIKE '^[(].*[)]$'
              THEN concat('-', regexp_replace(trim(r.subtotal_amt), '[()$, ]', ''))
              ELSE regexp_replace(trim(r.subtotal_amt), '[$, ]', '') END AS DECIMAL(18,2)) AS subtotal_amt,
    CAST(CASE WHEN trim(r.discount_amt) RLIKE '^[(].*[)]$'
              THEN concat('-', regexp_replace(trim(r.discount_amt), '[()$, ]', ''))
              ELSE regexp_replace(trim(coalesce(r.discount_amt, '0')), '[$, ]', '') END AS DECIMAL(18,2)) AS discount_amt,
    CAST(CASE WHEN trim(r.tax_amt) RLIKE '^[(].*[)]$'
              THEN concat('-', regexp_replace(trim(r.tax_amt), '[()$, ]', ''))
              ELSE regexp_replace(trim(coalesce(r.tax_amt, '0')), '[$, ]', '') END AS DECIMAL(18,2)) AS tax_amt,
    CAST(CASE WHEN trim(r.total_amt) RLIKE '^[(].*[)]$'
              THEN concat('-', regexp_replace(trim(r.total_amt), '[()$, ]', ''))
              ELSE regexp_replace(trim(r.total_amt), '[$, ]', '') END AS DECIMAL(18,2)) AS total_amt,
    CASE
        WHEN upper(trim(r.currency_cd)) IN ('USD', 'CAD') THEN upper(trim(r.currency_cd))
        -- TODO(JT): derive from synth_stage.stg_store.currency_cd (RDE-1720). List frozen at the 2021 store master.
        WHEN coalesce(trim(r.currency_cd), '') = ''
             AND upper(trim(r.store_id)) IN ('S0405', 'S0406', 'S0411', 'S0412', 'S0418', 'S0419', 'S0423', 'S0431')
            THEN 'CAD'
        WHEN coalesce(trim(r.currency_cd), '') = '' THEN 'USD'
        ELSE upper(trim(r.currency_cd))
    END                                                              AS currency_cd,
    CASE WHEN coalesce(trim(r.source_system), '') = '' THEN 'POS_STORELINE' ELSE upper(trim(r.source_system)) END
                                                                     AS source_system,
    CASE
        WHEN lower(trim(r.record_hash)) RLIKE '^[0-9a-f]{32}$' THEN lower(trim(r.record_hash))
        ELSE md5(concat_ws('|', coalesce(r.txn_id, ''), coalesce(r.store_id, ''), coalesce(r.register_id, ''),
                           coalesce(r.txn_ts, ''), coalesce(r.business_date, ''), coalesce(r.txn_type, ''),
                           coalesce(r.tender_type, ''), coalesce(r.total_amt, '')))
    END                                                              AS record_hash,
    r.ingest_dt                                                      AS ingest_dt
FROM synth_raw.pos_transactions_raw r
WHERE r.ingest_dt = '${hivevar:ingest_dt}'
  AND coalesce(upper(trim(r.txn_id)), '') <> 'TXN_ID';


-- -----------------------------------------------------------------------------------------------------
-- 2. Business date and reject classification. The first failing rule wins (order matches POS_REJECT_RULES).
-- -----------------------------------------------------------------------------------------------------
CREATE TEMPORARY TABLE tmp_pos_txn_checked STORED AS ORC AS
SELECT
    c.*,
    CASE
        WHEN c.txn_id IS NULL OR NOT (c.txn_id RLIKE '^TS[0-9]{4}[0-9]{8}[0-9]{5}$')       THEN 'BAD_TXN_ID'
        WHEN c.store_id IS NULL OR NOT (c.store_id RLIKE '^S[0-9]{4}$')                   THEN 'BAD_STORE_ID'
        WHEN substr(c.txn_id, 2, 5) <> c.store_id                                         THEN 'TXN_STORE_MISMATCH'
        WHEN c.txn_ts IS NULL                                                             THEN 'BAD_TXN_TS'
        WHEN c.business_dt IS NULL                                                        THEN 'BAD_BUSINESS_DATE'
        WHEN c.business_dt > '${hivevar:business_dt}'                                     THEN 'FUTURE_BUSINESS_DATE'
        WHEN c.business_dt < date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
                                                                                          THEN 'OUTSIDE_LATE_WINDOW'
        WHEN c.txn_type NOT IN ('SALE', 'RETURN', 'VOID', 'NO_SALE')                       THEN 'BAD_TXN_TYPE'
        WHEN c.txn_type IN ('SALE', 'RETURN')
             AND (c.tender_type IS NULL
                  OR c.tender_type NOT IN ('CASH', 'CREDIT', 'DEBIT', 'GIFT_CARD', 'MOBILE_WALLET', 'STORE_CREDIT'))
                                                                                          THEN 'BAD_TENDER'
        WHEN c.txn_type IN ('SALE', 'RETURN') AND (c.total_amt IS NULL OR c.subtotal_amt IS NULL)
                                                                                          THEN 'BAD_AMOUNT'
        WHEN c.txn_type = 'SALE' AND c.total_amt < 0                                      THEN 'NEGATIVE_SALE'
        -- 5 cents covers the register's per-line tax rounding
        WHEN c.txn_type = 'SALE'
             AND abs(c.subtotal_amt - coalesce(c.discount_amt, 0) + coalesce(c.tax_amt, 0) - c.total_amt) > 0.05
                                                                                          THEN 'TOTAL_MISMATCH'
        WHEN c.currency_cd NOT IN ('USD', 'CAD')                                          THEN 'BAD_CURRENCY'
        ELSE NULL
    END                                                              AS reject_reason
FROM (
    SELECT
        p.*,
        -- the register's business date wins (24h stores roll the day at 04:00), txn_ts is the fallback
        coalesce(p.business_date_parsed, date_format(p.txn_ts, 'yyyy-MM-dd')) AS business_dt
    FROM tmp_pos_txn_parsed p
) c;


-- -----------------------------------------------------------------------------------------------------
-- 3. Merge with rows already staged for the affected business dates, de-duplicate, and write staged rows
--    and rejects from one scan (multi-insert).
-- -----------------------------------------------------------------------------------------------------
FROM (
    SELECT
        u.*,
        sum(CASE WHEN u.reject_reason IS NULL THEN u.copies ELSE 0 END)
            OVER (PARTITION BY u.txn_id)                             AS dup_count_total,
        ROW_NUMBER() OVER (
            PARTITION BY u.txn_id
            ORDER BY CASE WHEN u.reject_reason IS NULL THEN 0 ELSE 1 END,
                     u.txn_ts DESC,
                     u.is_new,
                     u.record_hash
        )                                                            AS keep_rank
    FROM (
        SELECT
            n.txn_id, n.store_id, n.register_id, n.txn_ts, n.cashier_id, n.loyalty_id, n.txn_type,
            n.tender_type, n.item_count, n.subtotal_amt, n.discount_amt, n.tax_amt, n.total_amt,
            n.currency_cd, n.source_system, n.record_hash,
            1                                                        AS copies,
            n.ingest_dt,
            CAST(NULL AS TIMESTAMP)                                  AS prior_load_ts,
            n.business_dt,
            n.reject_reason,
            1                                                        AS is_new
        FROM tmp_pos_txn_checked n

        UNION ALL

        SELECT
            e.txn_id, e.store_id, e.register_id, e.txn_ts, e.cashier_id, e.loyalty_id, e.txn_type,
            e.tender_type, e.item_count, e.subtotal_amt, e.discount_amt, e.tax_amt, e.total_amt,
            e.currency_cd, e.source_system, e.record_hash,
            coalesce(e.dup_count, 1)                                 AS copies,
            e.ingest_dt,
            e.load_ts                                                AS prior_load_ts,
            e.business_dt,
            CAST(NULL AS STRING)                                     AS reject_reason,
            0                                                        AS is_new
        FROM synth_stage.stg_pos_transactions e
        LEFT SEMI JOIN (
            SELECT DISTINCT k.business_dt FROM tmp_pos_txn_checked k WHERE k.reject_reason IS NULL
        ) affected
          ON (e.business_dt = affected.business_dt)
        WHERE e.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
          AND e.business_dt <= '${hivevar:business_dt}'
          -- a re-run of the same drop replaces its own rows instead of counting them as duplicates
          AND e.ingest_dt <> '${hivevar:ingest_dt}'
    ) u
) m
INSERT OVERWRITE TABLE synth_stage.stg_pos_transactions PARTITION (business_dt)
SELECT
    m.txn_id,
    m.store_id,
    m.register_id,
    m.txn_ts,
    m.cashier_id,
    m.loyalty_id,
    m.txn_type,
    m.tender_type,
    m.item_count,
    m.subtotal_amt,
    m.discount_amt,
    m.tax_amt,
    m.total_amt,
    m.currency_cd,
    m.source_system,
    m.record_hash,
    CAST(m.dup_count_total AS INT)                                   AS dup_count,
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
    m.store_id,
    m.register_id,
    m.txn_ts,
    m.business_dt,
    m.txn_type,
    m.tender_type,
    m.subtotal_amt,
    m.discount_amt,
    m.tax_amt,
    m.total_amt,
    m.currency_cd,
    m.record_hash,
    m.ingest_dt
WHERE m.is_new = 1
  AND m.reject_reason IS NOT NULL;


-- -----------------------------------------------------------------------------------------------------
-- 4. Run summary for the DR log: staged rows per business date touched by this drop, plus reject counts.
--    Operations paste this into the incident ticket so the Spark re-run can be reconciled later.
-- -----------------------------------------------------------------------------------------------------
SELECT
    coalesce(s.business_dt, j.business_dt)                           AS business_dt,
    coalesce(s.staged_txn_cnt, 0)                                    AS staged_txn_cnt,
    coalesce(s.from_this_drop_cnt, 0)                                AS from_this_drop_cnt,
    coalesce(s.multi_copy_txn_cnt, 0)                                AS multi_copy_txn_cnt,
    coalesce(s.sale_total_amt, 0)                                    AS sale_total_amt,
    coalesce(j.rejected_cnt, 0)                                      AS rejected_cnt,
    j.top_reject_reason
FROM (
    SELECT
        t.business_dt,
        count(*)                                                     AS staged_txn_cnt,
        sum(CASE WHEN t.ingest_dt = '${hivevar:ingest_dt}' THEN 1 ELSE 0 END) AS from_this_drop_cnt,
        sum(CASE WHEN t.dup_count > 1 THEN 1 ELSE 0 END)             AS multi_copy_txn_cnt,
        sum(CASE WHEN t.txn_type = 'SALE' THEN t.total_amt ELSE 0 END) AS sale_total_amt
    FROM synth_stage.stg_pos_transactions t
    WHERE t.business_dt >= date_sub('${hivevar:business_dt}', ${hivevar:late_window_days})
      AND t.business_dt <= '${hivevar:business_dt}'
    GROUP BY t.business_dt
) s
FULL OUTER JOIN (
    SELECT
        x.business_dt,
        sum(x.reason_cnt)                                            AS rejected_cnt,
        max(CASE WHEN x.reason_rank = 1 THEN x.reject_reason END)    AS top_reject_reason
    FROM (
        SELECT
            coalesce(q.business_dt, 'UNKNOWN')                       AS business_dt,
            q.reject_reason,
            count(*)                                                 AS reason_cnt,
            ROW_NUMBER() OVER (PARTITION BY coalesce(q.business_dt, 'UNKNOWN') ORDER BY count(*) DESC)
                                                                     AS reason_rank
        FROM tmp_pos_txn_checked q
        WHERE q.reject_reason IS NOT NULL
        GROUP BY coalesce(q.business_dt, 'UNKNOWN'), q.reject_reason
    ) x
    GROUP BY x.business_dt
) j
  ON (s.business_dt = j.business_dt)
ORDER BY business_dt;


DROP TABLE IF EXISTS tmp_pos_txn_checked;
DROP TABLE IF EXISTS tmp_pos_txn_parsed;
