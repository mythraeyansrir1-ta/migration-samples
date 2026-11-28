-- =====================================================================================================
-- impala_inventory_exceptions.sql                                                       (Impala 3.2)
--
-- Inventory exception list for the store replenishment desk: positions that will run out before the next
-- delivery can arrive, positions that are overstocked and aged, negative / phantom stock, and suppliers
-- whose late shipments put a position at risk. One row per exception, prioritised and ranked per store.
--
-- Run by reporting/inventory_exception_report.py (InventoryExceptionReportJob) through
-- impala_utils.run_impala_query after common.sql_runner.render_sql substituted ${hivevar:...}
-- (impala-shell --var is not used). Needs `REFRESH synth_mart.inventory_health` after
-- analytics/inventory_health.py ran (impala_refresh.sh).
--
-- Sources : synth_mart.inventory_health (latest snapshot on or before run_dt, max 3 days old)
--           synth_core.v_inventory_position_latest (current pipeline, product and store attributes)
--
-- Priorities:
--   P1  STOCKOUT_IMMINENT   risk band CRITICAL and nothing in transit / on order to cover the lead time
--   P1  NEGATIVE_STOCK      on hand below zero (receipt not booked or theft), shelf count needed
--   P2  STOCKOUT_RISK       risk band HIGH, or CRITICAL with partial cover
--   P2  SUPPLIER_LATE       late shipment rate >= 30 % over 90 days on a position below safety stock
--   P3  OVERSTOCK_AGED      overstock and aged, value at cost above 500
--   P3  PHANTOM_STOCK       stock on hand but no sales for 28 days on a fast-moving class A item
--
-- Parameters (hivevar):
--   run_dt : business date of the report, YYYY-MM-DD
--
-- Change history:
--   2020-11-03  RDE-990   MO   initial version (CRITICAL and HIGH only)
--   2021-10-05  RDE-1380  MO   pipeline cover from v_inventory_position_latest, NEGATIVE_STOCK
--   2022-12-13  RDE-1844  HW   supplier late and phantom stock exceptions, ranking per store
--   2024-01-09  RDE-2262  HW   3-day freshness guard on inventory_health
-- =====================================================================================================

SET REQUEST_POOL='root.synthmart.reporting';
SET MEM_LIMIT=8gb;
SET MT_DOP=4;

WITH latest_health AS (
    SELECT MAX(h.snapshot_dt) AS snapshot_dt
    FROM synth_mart.inventory_health h
    WHERE h.snapshot_dt >= to_date(days_sub(CAST('${hivevar:run_dt}' AS TIMESTAMP), 3))
      AND h.snapshot_dt <= '${hivevar:run_dt}'
),

health AS (
    SELECT
        h.store_id,
        h.sku_id,
        h.category_cd,
        h.abc_class,
        h.xyz_class,
        h.on_hand_qty,
        h.available_qty,
        h.days_of_supply,
        h.forecast_units_next_4w,
        h.projected_stockout_date,
        h.stockout_risk_band,
        h.overstock_flag,
        h.aged_inventory_flag,
        h.reorder_point,
        h.recommended_order_qty,
        h.supplier_id,
        h.supplier_lead_time_days,
        h.avg_fill_rate_90d,
        h.late_shipment_rate_90d,
        h.snapshot_dt
    FROM synth_mart.inventory_health h
    JOIN /* +BROADCAST */ latest_health lh
      ON h.snapshot_dt = lh.snapshot_dt
    WHERE h.snapshot_dt >= to_date(days_sub(CAST('${hivevar:run_dt}' AS TIMESTAMP), 3))
      AND h.snapshot_dt <= '${hivevar:run_dt}'
),

positions AS (
    SELECT
        h.*,
        v.store_name,
        v.region_cd,
        v.district_cd,
        v.product_name,
        v.dept_name,
        v.in_transit_qty,
        v.on_order_qty,
        v.safety_stock_qty,
        v.avg_daily_units_28d,
        v.inventory_value_cost,
        v.is_active,
        -- units that can arrive inside the supplier lead time: in transit always, on order counts half
        ZEROIFNULL(v.in_transit_qty) + ZEROIFNULL(v.on_order_qty) / 2                   AS pipeline_cover_qty,
        ZEROIFNULL(v.avg_daily_units_28d) * NVL(h.supplier_lead_time_days, 7)          AS lead_time_demand_qty
    FROM health h
    JOIN /* +SHUFFLE */ synth_core.v_inventory_position_latest v
      ON v.store_id = h.store_id
     AND v.sku_id = h.sku_id
),

exceptions AS (
    SELECT
        p.*,
        CASE
            WHEN p.on_hand_qty < 0                                                       THEN 'NEGATIVE_STOCK'
            WHEN p.stockout_risk_band = 'CRITICAL'
                 AND ZEROIFNULL(p.available_qty) + p.pipeline_cover_qty < p.lead_time_demand_qty THEN 'STOCKOUT_IMMINENT'
            WHEN p.stockout_risk_band IN ('CRITICAL', 'HIGH')                            THEN 'STOCKOUT_RISK'
            WHEN p.late_shipment_rate_90d >= 0.30
                 AND ZEROIFNULL(p.available_qty) < ZEROIFNULL(p.safety_stock_qty)        THEN 'SUPPLIER_LATE'
            WHEN p.overstock_flag AND p.aged_inventory_flag AND p.inventory_value_cost > 500 THEN 'OVERSTOCK_AGED'
            WHEN p.abc_class = 'A' AND p.on_hand_qty > 0 AND ZEROIFNULL(p.avg_daily_units_28d) = 0
                                                                                         THEN 'PHANTOM_STOCK'
            ELSE NULL
        END                                                          AS exception_type
    FROM positions p
    WHERE p.is_active
),

prioritised AS (
    SELECT
        e.*,
        DECODE(e.exception_type,
               'NEGATIVE_STOCK', 1, 'STOCKOUT_IMMINENT', 1,
               'STOCKOUT_RISK', 2, 'SUPPLIER_LATE', 2,
               'OVERSTOCK_AGED', 3, 'PHANTOM_STOCK', 3, 9)          AS priority,
        -- lost sales exposure for stock-outs, tied-up capital for overstock
        CASE
            WHEN e.exception_type IN ('STOCKOUT_IMMINENT', 'STOCKOUT_RISK', 'SUPPLIER_LATE', 'NEGATIVE_STOCK')
                THEN ZEROIFNULL(e.forecast_units_next_4w) * ZEROIFNULL(e.inventory_value_cost / NULLIFZERO(e.on_hand_qty))
            ELSE ZEROIFNULL(e.inventory_value_cost)
        END                                                          AS exposure_amt
    FROM exceptions e
    WHERE e.exception_type IS NOT NULL
),

ranked AS (
    SELECT
        r.*,
        ROW_NUMBER() OVER (PARTITION BY r.store_id ORDER BY r.priority, r.exposure_amt DESC, r.sku_id) AS rank_in_store,
        COUNT(*) OVER (PARTITION BY r.store_id)                      AS store_exception_cnt,
        SUM(CASE WHEN r.priority = 1 THEN 1 ELSE 0 END) OVER (PARTITION BY r.region_cd) AS region_p1_cnt
    FROM prioritised r
)

SELECT
    k.snapshot_dt,
    CONCAT('P', CAST(k.priority AS STRING))                          AS priority,
    k.exception_type,
    k.region_cd,
    k.district_cd,
    k.store_id,
    k.store_name,
    k.sku_id,
    k.product_name,
    k.dept_name,
    k.category_cd,
    k.abc_class,
    k.xyz_class,
    k.on_hand_qty,
    k.available_qty,
    k.in_transit_qty,
    k.on_order_qty,
    k.days_of_supply,
    ROUND(k.forecast_units_next_4w, 1)                               AS forecast_units_next_4w,
    k.projected_stockout_date,
    k.reorder_point,
    k.recommended_order_qty,
    k.supplier_id,
    k.supplier_lead_time_days,
    ROUND(k.late_shipment_rate_90d * 100, 1)                         AS late_shipment_rate_pct,
    ROUND(k.exposure_amt, 2)                                         AS exposure_amt,
    k.rank_in_store,
    k.store_exception_cnt,
    k.region_p1_cnt
FROM ranked k
-- the desk works the top 25 per store, the full list goes to the CSV attachment from the job
WHERE k.rank_in_store <= 25
ORDER BY k.priority, k.region_cd, k.store_id, k.rank_in_store
LIMIT 20000;
