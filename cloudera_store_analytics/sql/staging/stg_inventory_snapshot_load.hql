-- =====================================================================================================
-- stg_inventory_snapshot_load.hql
--
-- Stages the nightly WMS inventory snapshot (WMS_INV_SNAP_yyyymmdd.txt, fixed width, 74 characters)
-- from synth_raw.inventory_snapshot_raw into synth_stage.stg_inventory_snapshot.
--
-- Primary load path, executed by engineering/staging/stage_sql_driven.py (StageInventorySnapshotJob)
-- through SqlRunner. Must stay parseable by Spark SQL 2.4 and Hive 2.1 (beeline DR path).
--
-- Source  : synth_raw.inventory_snapshot_raw  RegexSerDe over the fixed-width file, every column STRING:
--             store_id(5) sku_id(10) on_hand_qty(7) on_order_qty(7) in_transit_qty(7) reserved_qty(7)
--             safety_stock_qty(7) snapshot_ts(19) location_type(5)
--           Quantities are right aligned and zero padded ('0000123'). The WMS writes a negative value
--           as '-000012'. DC rows carry the DC id left aligned in the store column ('DC01 ').
--           Lines that do not match the regex come back from the SerDe as all-NULL rows.
-- Target  : synth_stage.stg_inventory_snapshot  managed parquet, partition snapshot_dt (static)
-- Grain   : one row per store_id (or DC id) x sku_id per snapshot
-- Volume  : ~290M rows per night in production (1,204 stores + 4 DCs x ranged SKUs), 6-9 minutes
--
-- Parameters (hivevar):
--   snapshot_dt : snapshot date, YYYY-MM-DD (the WMS cut runs between 23:30 and 04:30 local time)
--
-- Usage:
--   beeline -u "$HIVE_JDBC_URL" --hivevar snapshot_dt=2024-01-15 \
--           -f sql/staging/stg_inventory_snapshot_load.hql
--
-- Rules (WMS interface spec v3.2, RDE-1309):
--   * negative on-hand is kept. It is a real signal (sales booked before the receipt) used by the
--     phantom-inventory and shrink views, fact_inventory_builder floors available_qty at zero.
--   * negative on-order / in-transit / reserved / safety stock values are WMS artefacts after PO
--     cancellations and are floored at zero here.
--   * a snapshot_ts more than one day away from snapshot_dt means the store missed the cut and the WMS
--     re-sent yesterday's position. Those rows are rejected (STALE_SNAPSHOT) so the store shows up as
--     missing in the completeness check instead of silently carrying old stock.
--   * duplicate store/sku lines (WMS re-extract after a failed transfer) keep the latest snapshot_ts.
--
-- The last statement returns the reject profile, StageInventorySnapshotJob logs it and compares the
-- distinct store count against synth_core.dim_store (store completeness check).
--
-- Change history:
--   2019-09-17  RDE-301   RB   initial version, LOAD DATA into a delimited stage table
--   2020-06-02  RDE-822   RB   RegexSerDe raw table, trims and casts moved here
--   2021-08-24  RDE-1309  DL   negative quantity rules, STALE_SNAPSHOT reject
--   2022-02-08  RDE-1544  AS   runs through SqlRunner (Spark), beeline kept for DR
--   2023-03-14  RDE-1891  DL   DC rows: location_type DC and DC01-DC04 ids accepted
-- =====================================================================================================

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET mapreduce.job.queuename=root.synthmart.etl;
SET mapreduce.map.memory.mb=4096;
SET mapreduce.reduce.memory.mb=6144;
SET hive.exec.reducers.bytes.per.reducer=268435456;


-- -----------------------------------------------------------------------------------------------------
-- 1. Trim / cast the fixed-width fields, validate, de-duplicate and overwrite the snapshot partition.
-- -----------------------------------------------------------------------------------------------------
WITH raw_fields AS (
    SELECT
        upper(trim(r.store_id))                                      AS store_id,
        upper(trim(r.sku_id))                                        AS sku_id,
        CAST(trim(r.on_hand_qty) AS INT)                             AS on_hand_qty,
        CAST(trim(r.on_order_qty) AS INT)                            AS on_order_qty,
        CAST(trim(r.in_transit_qty) AS INT)                          AS in_transit_qty,
        CAST(trim(r.reserved_qty) AS INT)                            AS reserved_qty,
        CAST(trim(r.safety_stock_qty) AS INT)                        AS safety_stock_qty,
        CAST(from_unixtime(unix_timestamp(trim(r.snapshot_ts), 'yyyy-MM-dd HH:mm:ss')) AS TIMESTAMP)
                                                                     AS snapshot_ts,
        upper(trim(r.location_type))                                 AS location_type
    FROM synth_raw.inventory_snapshot_raw r
    WHERE r.snapshot_dt = '${hivevar:snapshot_dt}'
),

validated AS (
    SELECT
        f.*,
        CASE
            WHEN f.store_id IS NULL AND f.sku_id IS NULL                              THEN 'UNPARSEABLE_LINE'
            WHEN f.location_type NOT IN ('STORE', 'DC')                               THEN 'BAD_LOCATION_TYPE'
            WHEN f.location_type = 'STORE' AND NOT (f.store_id RLIKE '^S[0-9]{4}$')   THEN 'BAD_STORE_ID'
            WHEN f.location_type = 'DC' AND NOT (f.store_id RLIKE '^DC0[1-4]$')       THEN 'BAD_DC_ID'
            WHEN f.sku_id IS NULL OR NOT (f.sku_id RLIKE '^SKU[0-9]{7}$')             THEN 'BAD_SKU'
            WHEN f.on_hand_qty IS NULL                                               THEN 'BAD_ON_HAND'
            WHEN f.snapshot_ts IS NULL                                               THEN 'BAD_SNAPSHOT_TS'
            WHEN abs(datediff(f.snapshot_ts, '${hivevar:snapshot_dt}')) > 1          THEN 'STALE_SNAPSHOT'
            ELSE NULL
        END                                                          AS reject_reason
    FROM raw_fields f
),

ranked AS (
    SELECT
        v.store_id,
        v.sku_id,
        v.on_hand_qty,
        greatest(coalesce(v.on_order_qty, 0), 0)                     AS on_order_qty,
        greatest(coalesce(v.in_transit_qty, 0), 0)                   AS in_transit_qty,
        greatest(coalesce(v.reserved_qty, 0), 0)                     AS reserved_qty,
        greatest(coalesce(v.safety_stock_qty, 0), 0)                 AS safety_stock_qty,
        v.snapshot_ts,
        v.location_type,
        ROW_NUMBER() OVER (
            PARTITION BY v.store_id, v.sku_id
            ORDER BY v.snapshot_ts DESC, v.on_hand_qty DESC
        )                                                            AS copy_nbr
    FROM validated v
    WHERE v.reject_reason IS NULL
)

INSERT OVERWRITE TABLE synth_stage.stg_inventory_snapshot PARTITION (snapshot_dt = '${hivevar:snapshot_dt}')
SELECT
    k.store_id,
    k.sku_id,
    k.on_hand_qty,
    k.on_order_qty,
    k.in_transit_qty,
    k.reserved_qty,
    k.safety_stock_qty,
    k.snapshot_ts,
    k.location_type,
    current_timestamp()                                              AS load_ts
FROM ranked k
WHERE k.copy_nbr = 1
-- one file set per store keeps fact_inventory_builder's store-level reads cheap
DISTRIBUTE BY k.store_id
SORT BY k.store_id, k.sku_id;


-- -----------------------------------------------------------------------------------------------------
-- 2. Partition summary per location type (printed by beeline).
-- -----------------------------------------------------------------------------------------------------
SELECT
    i.location_type,
    count(*)                                                         AS row_cnt,
    count(DISTINCT i.store_id)                                       AS location_cnt,
    count(DISTINCT i.sku_id)                                         AS sku_cnt,
    sum(CASE WHEN i.on_hand_qty < 0 THEN 1 ELSE 0 END)               AS negative_on_hand_cnt,
    sum(CASE WHEN i.on_hand_qty = 0 THEN 1 ELSE 0 END)               AS zero_on_hand_cnt,
    sum(CASE WHEN i.on_hand_qty - i.reserved_qty < i.safety_stock_qty THEN 1 ELSE 0 END)
                                                                     AS below_safety_cnt,
    sum(CAST(i.on_hand_qty AS BIGINT))                               AS total_on_hand_units,
    sum(CAST(i.in_transit_qty AS BIGINT))                            AS total_in_transit_units,
    min(i.snapshot_ts)                                               AS first_snapshot_ts,
    max(i.snapshot_ts)                                               AS last_snapshot_ts
FROM synth_stage.stg_inventory_snapshot i
WHERE i.snapshot_dt = '${hivevar:snapshot_dt}'
GROUP BY i.location_type;


-- -----------------------------------------------------------------------------------------------------
-- 3. Reject profile (same rules as step 1 - keep in sync). One row per reason with the number of
--    affected locations, so a single store missing the WMS cut is easy to spot in the job log.
-- -----------------------------------------------------------------------------------------------------
WITH profile_fields AS (
    SELECT
        upper(trim(r.store_id))                                      AS store_id,
        upper(trim(r.sku_id))                                        AS sku_id,
        CAST(trim(r.on_hand_qty) AS INT)                             AS on_hand_qty,
        CAST(from_unixtime(unix_timestamp(trim(r.snapshot_ts), 'yyyy-MM-dd HH:mm:ss')) AS TIMESTAMP)
                                                                     AS snapshot_ts,
        upper(trim(r.location_type))                                 AS location_type
    FROM synth_raw.inventory_snapshot_raw r
    WHERE r.snapshot_dt = '${hivevar:snapshot_dt}'
),

profile_ranked AS (
    SELECT
        p.*,
        ROW_NUMBER() OVER (PARTITION BY p.store_id, p.sku_id ORDER BY p.snapshot_ts DESC) AS copy_nbr
    FROM profile_fields p
),

profile_flagged AS (
    SELECT
        g.store_id,
        CASE
            WHEN g.store_id IS NULL AND g.sku_id IS NULL                              THEN 'UNPARSEABLE_LINE'
            WHEN g.location_type NOT IN ('STORE', 'DC')                               THEN 'BAD_LOCATION_TYPE'
            WHEN g.location_type = 'STORE' AND NOT (g.store_id RLIKE '^S[0-9]{4}$')   THEN 'BAD_STORE_ID'
            WHEN g.location_type = 'DC' AND NOT (g.store_id RLIKE '^DC0[1-4]$')       THEN 'BAD_DC_ID'
            WHEN g.sku_id IS NULL OR NOT (g.sku_id RLIKE '^SKU[0-9]{7}$')             THEN 'BAD_SKU'
            WHEN g.on_hand_qty IS NULL                                               THEN 'BAD_ON_HAND'
            WHEN g.snapshot_ts IS NULL                                               THEN 'BAD_SNAPSHOT_TS'
            WHEN abs(datediff(g.snapshot_ts, '${hivevar:snapshot_dt}')) > 1          THEN 'STALE_SNAPSHOT'
            WHEN g.copy_nbr > 1                                                      THEN 'DUPLICATE_LINE'
            ELSE 'LOADED'
        END                                                          AS reject_reason
    FROM profile_ranked g
)

SELECT
    x.reject_reason,
    count(*)                                                         AS row_cnt,
    count(DISTINCT x.store_id)                                       AS location_cnt,
    min(x.store_id)                                                  AS sample_location
FROM profile_flagged x
GROUP BY x.reject_reason;
