-- =====================================================================================================
-- stg_shipments_load.hql
--
-- Stages the daily TMS shipment extract (SHIPMENTS_yyyymmdd.csv) from synth_raw.shipments_raw into
-- synth_stage.stg_shipments, deriving transit_days and is_late.
--
-- Primary load path, executed by engineering/staging/stage_sql_driven.py (StageShipmentsJob) through
-- SqlRunner. Kept parseable by Hive 2.1 for the beeline DR path.
--
-- Source  : synth_raw.shipments_raw   TEXTFILE ',' with header, partition ingest_dt, all STRING
-- Target  : synth_stage.stg_shipments managed parquet, partition ship_dt (dynamic)
-- Grain   : one row per shipment_id x sku_id
-- Volume  : 1.1M-1.6M lines per extract (35 days of DC -> store shipments), about 4 minutes
--
-- The TMS extract is a rolling full extract: every file holds ALL shipment lines shipped in the last
-- 35 days with their current status (RDE-1802). Rewriting each ship_dt partition found in the file
-- is therefore safe and keeps status updates (IN_TRANSIT -> RECEIVED) without a merge. Lines shipped
-- before the window are ignored here - the monthly TMS full extract covers long-lead import POs.
-- Do not "optimise" this into an append: received_qty and status change after the ship date.
--
-- Parameters (hivevar):
--   business_dt : business date of the extract, YYYY-MM-DD. Used as "today" for open shipments.
--   ingest_dt   : raw partition to stage, YYYY-MM-DD
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar business_dt=2024-01-15 --hivevar ingest_dt=2024-01-15 \
--           -f sql/staging/stg_shipments_load.hql
--
-- Derived columns:
--   transit_days : received lines -> days between ship and receipt. Open lines -> days in transit so
--                  far (business_dt - ship date). Cancelled lines -> NULL.
--   is_late      : received after expected_arrival_date, or still open after it, or flagged DELAYED by
--                  the carrier. Cancelled lines are never late.
--
-- Change history:
--   2019-10-08  RDE-322   RB   initial version
--   2020-11-30  RDE-1003  MO   status normalisation for the carrier portal codes (RCVD, CNCL, ...)
--   2021-06-15  RDE-1222  MO   status re-derived from quantities when the TMS status lags
--   2022-02-08  RDE-1544  AS   runs through SqlRunner (Spark), beeline kept for DR
--   2022-10-04  RDE-1802  DL   35-day rolling window guard, dynamic ship_dt overwrite
--   2023-12-05  RDE-2231  HW   transit_days for open lines (replenishment wanted ageing of in-transit)
-- =====================================================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=400;
SET hive.exec.max.dynamic.partitions.pernode=100;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET mapreduce.job.queuename=root.synthmart.etl;


-- -----------------------------------------------------------------------------------------------------
-- 1. Parse, normalise status, derive transit metrics and rewrite the ship_dt partitions in the window.
-- -----------------------------------------------------------------------------------------------------
WITH raw_src AS (
    SELECT
        upper(trim(r.shipment_id))                                   AS shipment_id,
        upper(trim(r.po_number))                                     AS po_number,
        upper(trim(r.supplier_id))                                   AS supplier_id,
        upper(trim(r.origin_dc_id))                                  AS origin_dc_id,
        upper(trim(r.dest_store_id))                                 AS dest_store_id,
        upper(trim(r.sku_id))                                        AS sku_id,
        CAST(trim(r.shipped_qty) AS INT)                             AS shipped_qty,
        CAST(trim(r.received_qty) AS INT)                            AS received_qty_raw,
        CAST(from_unixtime(unix_timestamp(regexp_replace(trim(r.ship_ts), 'T', ' '), 'yyyy-MM-dd HH:mm:ss'))
             AS TIMESTAMP)                                           AS ship_ts,
        CASE
            WHEN trim(r.expected_arrival_date) RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                THEN CAST(trim(r.expected_arrival_date) AS DATE)
            WHEN trim(r.expected_arrival_date) RLIKE '^[0-9]{8}$'
                THEN CAST(from_unixtime(unix_timestamp(trim(r.expected_arrival_date), 'yyyyMMdd'), 'yyyy-MM-dd') AS DATE)
        END                                                          AS expected_arrival_date,
        CAST(from_unixtime(unix_timestamp(regexp_replace(trim(r.received_ts), 'T', ' '), 'yyyy-MM-dd HH:mm:ss'))
             AS TIMESTAMP)                                           AS received_ts,
        upper(trim(r.carrier_cd))                                    AS carrier_cd_raw,
        regexp_replace(upper(trim(r.shipment_status)), '[ -]+', '_') AS status_raw
    FROM synth_raw.shipments_raw r
    WHERE r.ingest_dt = '${hivevar:ingest_dt}'
      AND coalesce(upper(trim(r.shipment_id)), '') <> 'SHIPMENT_ID'
),

normalised AS (
    SELECT
        s.shipment_id, s.po_number, s.supplier_id, s.origin_dc_id, s.dest_store_id, s.sku_id,
        s.shipped_qty,
        CASE WHEN s.received_ts IS NULL THEN coalesce(s.received_qty_raw, 0)
             ELSE coalesce(s.received_qty_raw, s.shipped_qty)
        END                                                          AS received_qty,
        s.ship_ts,
        s.expected_arrival_date,
        s.received_ts,
        CASE WHEN s.carrier_cd_raw RLIKE '^CRR0[1-5]$' THEN s.carrier_cd_raw END
                                                                     AS carrier_cd,
        CASE s.status_raw
            WHEN 'RCVD'      THEN 'RECEIVED'
            WHEN 'DELIVERED' THEN 'RECEIVED'
            WHEN 'PART'      THEN 'PARTIAL'
            WHEN 'SHORT'     THEN 'PARTIAL'
            WHEN 'CNCL'      THEN 'CANCELLED'
            WHEN 'CANCELED'  THEN 'CANCELLED'
            WHEN 'DLY'       THEN 'DELAYED'
            WHEN 'INTRANSIT' THEN 'IN_TRANSIT'
            WHEN 'SHIPPED'   THEN 'IN_TRANSIT'
            ELSE s.status_raw
        END                                                          AS status_reported
    FROM raw_src s
),

derived AS (
    SELECT
        n.*,
        -- the TMS status lags the dock scans by up to a day, quantities win when they disagree (RDE-1222)
        CASE
            WHEN n.status_reported = 'CANCELLED'                                      THEN 'CANCELLED'
            WHEN n.received_ts IS NOT NULL AND n.received_qty >= n.shipped_qty        THEN 'RECEIVED'
            WHEN n.received_ts IS NOT NULL AND n.received_qty > 0                     THEN 'PARTIAL'
            WHEN n.received_ts IS NULL AND n.status_reported IN ('RECEIVED', 'PARTIAL') THEN 'IN_TRANSIT'
            ELSE n.status_reported
        END                                                          AS shipment_status,
        date_format(n.ship_ts, 'yyyy-MM-dd')                         AS ship_dt
    FROM normalised n
),

validated AS (
    SELECT
        d.*,
        CASE
            WHEN d.shipment_id IS NULL OR NOT (d.shipment_id RLIKE '^SHP[0-9]{9}$')     THEN 'BAD_SHIPMENT_ID'
            WHEN d.po_number IS NULL OR NOT (d.po_number RLIKE '^PO[0-9]{8}$')          THEN 'BAD_PO_NUMBER'
            WHEN d.supplier_id IS NULL OR NOT (d.supplier_id RLIKE '^SUP[0-9]{5}$')     THEN 'BAD_SUPPLIER_ID'
            WHEN d.origin_dc_id IS NULL OR NOT (d.origin_dc_id RLIKE '^DC0[1-4]$')      THEN 'BAD_ORIGIN_DC'
            WHEN d.dest_store_id IS NULL OR NOT (d.dest_store_id RLIKE '^S[0-9]{4}$')   THEN 'BAD_DEST_STORE'
            WHEN d.sku_id IS NULL OR NOT (d.sku_id RLIKE '^SKU[0-9]{7}$')               THEN 'BAD_SKU'
            WHEN d.shipped_qty IS NULL OR d.shipped_qty <= 0                           THEN 'BAD_SHIPPED_QTY'
            WHEN d.received_qty < 0                                                    THEN 'BAD_RECEIVED_QTY'
            WHEN d.ship_ts IS NULL                                                     THEN 'BAD_SHIP_TS'
            WHEN d.received_ts IS NOT NULL AND d.received_ts < d.ship_ts               THEN 'RECEIVED_BEFORE_SHIPPED'
            WHEN d.expected_arrival_date IS NULL                                       THEN 'BAD_EXPECTED_ARRIVAL'
            WHEN d.shipment_status NOT IN ('IN_TRANSIT', 'RECEIVED', 'PARTIAL', 'CANCELLED', 'DELAYED')
                                                                                       THEN 'BAD_STATUS'
            WHEN d.ship_dt > '${hivevar:business_dt}'                                  THEN 'FUTURE_SHIP_DATE'
            WHEN d.ship_dt < date_format(date_sub('${hivevar:business_dt}', 34), 'yyyy-MM-dd')
                                                                                       THEN 'OUTSIDE_EXTRACT_WINDOW'
            ELSE NULL
        END                                                          AS reject_reason
    FROM derived d
),

latest AS (
    SELECT
        v.*,
        ROW_NUMBER() OVER (
            PARTITION BY v.shipment_id, v.sku_id
            ORDER BY CASE WHEN v.received_ts IS NULL THEN 1 ELSE 0 END,
                     v.received_ts DESC,
                     v.received_qty DESC,
                     v.ship_ts DESC
        )                                                            AS copy_nbr
    FROM validated v
    WHERE v.reject_reason IS NULL
)

INSERT OVERWRITE TABLE synth_stage.stg_shipments PARTITION (ship_dt)
SELECT
    l.shipment_id,
    l.po_number,
    l.supplier_id,
    l.origin_dc_id,
    l.dest_store_id,
    l.sku_id,
    l.shipped_qty,
    l.received_qty,
    l.ship_ts,
    l.expected_arrival_date,
    l.received_ts,
    l.carrier_cd,
    l.shipment_status,
    CASE
        WHEN l.shipment_status = 'CANCELLED' THEN CAST(NULL AS INT)
        WHEN l.received_ts IS NOT NULL       THEN datediff(l.received_ts, l.ship_ts)
        ELSE datediff('${hivevar:business_dt}', l.ship_ts)
    END                                                              AS transit_days,
    CASE
        WHEN l.shipment_status = 'CANCELLED' THEN false
        WHEN l.shipment_status = 'DELAYED'   THEN true
        WHEN l.received_ts IS NOT NULL       THEN CAST(to_date(l.received_ts) AS DATE) > l.expected_arrival_date
        ELSE CAST('${hivevar:business_dt}' AS DATE) > l.expected_arrival_date
    END                                                              AS is_late,
    '${hivevar:ingest_dt}'                                           AS ingest_dt,
    current_timestamp()                                              AS load_ts,
    l.ship_dt
FROM latest l
WHERE l.copy_nbr = 1
DISTRIBUTE BY l.ship_dt;


-- -----------------------------------------------------------------------------------------------------
-- 2. Carrier performance over the rewritten window. StageShipmentsJob publishes late_rate per carrier
--    to Graphite (synthmart.store_analytics.stage_shipments.late_rate.<carrier>).
-- -----------------------------------------------------------------------------------------------------
SELECT
    coalesce(t.carrier_cd, 'UNKNOWN')                                AS carrier_cd,
    count(*)                                                         AS line_cnt,
    sum(CASE WHEN t.shipment_status = 'RECEIVED'   THEN 1 ELSE 0 END) AS received_cnt,
    sum(CASE WHEN t.shipment_status = 'PARTIAL'    THEN 1 ELSE 0 END) AS partial_cnt,
    sum(CASE WHEN t.shipment_status = 'IN_TRANSIT' THEN 1 ELSE 0 END) AS in_transit_cnt,
    sum(CASE WHEN t.shipment_status = 'DELAYED'    THEN 1 ELSE 0 END) AS delayed_cnt,
    sum(CASE WHEN t.shipment_status = 'CANCELLED'  THEN 1 ELSE 0 END) AS cancelled_cnt,
    round(avg(CASE WHEN t.received_ts IS NOT NULL THEN t.transit_days END), 2)
                                                                     AS avg_transit_days_received,
    max(CASE WHEN t.received_ts IS NULL AND t.shipment_status <> 'CANCELLED' THEN t.transit_days END)
                                                                     AS oldest_open_transit_days,
    round(sum(CASE WHEN t.is_late THEN 1 ELSE 0 END)
          / sum(CASE WHEN t.shipment_status <> 'CANCELLED' THEN 1 ELSE 0 END), 4)
                                                                     AS late_rate,
    round(sum(CAST(t.received_qty AS BIGINT)) / sum(CAST(t.shipped_qty AS BIGINT)), 4)
                                                                     AS fill_rate
FROM synth_stage.stg_shipments t
WHERE t.ship_dt >= date_format(date_sub('${hivevar:business_dt}', 34), 'yyyy-MM-dd')
  AND t.ship_dt <= '${hivevar:business_dt}'
  AND t.ingest_dt = '${hivevar:ingest_dt}'
GROUP BY coalesce(t.carrier_cd, 'UNKNOWN');
