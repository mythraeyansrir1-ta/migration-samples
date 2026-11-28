-- =====================================================================================================================
-- sql/views/v_inventory_position_latest.hql
--
-- Inventory positions of the most recent snapshot in fact_inventory_daily, with today's product hierarchy
-- (v_product_current, joined on sku_id) and the store attributes. DC positions have no store row and drop out.
--
-- MAX(snapshot_dt) is answered from partition metadata (hive.optimize.metadataonly, Impala partition key scans),
-- so the subquery does not scan the ~95M rows of a snapshot. If tonight's fact build is still running the view
-- keeps showing yesterday, the new partition only becomes visible when FactInventoryBuildJob registers it.
--
-- Readers: reporting/inventory_exception_report.py, sql/marts/impala_inventory_exceptions.sql
--
-- Change history
--   2020-06-22  RBW  RDE-742   first version for the inventory exception report
--   2021-10-11  RBW  RDE-1444  days_of_supply and avg_daily_units_28d exposed
--   2023-01-16  RBW  RDE-2012  joined to v_product_current instead of dim_product with is_current
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_core.v_inventory_position_latest;

CREATE VIEW synth_core.v_inventory_position_latest (
    store_sk                    COMMENT 'Surrogate key of the store',
    store_id                    COMMENT 'Store id',
    product_sk                  COMMENT 'Surrogate key of the product version of the snapshot',
    sku_id                      COMMENT 'Item SKU',
    on_hand_qty                 COMMENT 'Units physically on hand',
    on_order_qty                COMMENT 'Units on open purchase orders',
    in_transit_qty              COMMENT 'Units shipped to the store and not yet received',
    reserved_qty                COMMENT 'Units reserved for online orders and transfers',
    available_qty               COMMENT 'Sellable units',
    safety_stock_qty            COMMENT 'Safety stock target',
    is_stockout                 COMMENT 'True when nothing is available',
    is_below_safety             COMMENT 'True when available stock is below the safety stock',
    inventory_value_cost        COMMENT 'Stock on hand valued at cost, USD',
    avg_daily_units_28d         COMMENT 'Average units sold per day over the trailing 28 days',
    days_of_supply              COMMENT 'Days the available stock lasts at the trailing sales rate',
    load_ts                     COMMENT 'Time the fact row was written',
    snapshot_dt                 COMMENT 'Snapshot date (YYYY-MM-DD), the latest loaded',
    product_name                COMMENT 'Current item description',
    brand                       COMMENT 'Current brand name',
    dept_cd                     COMMENT 'Current department code',
    dept_name                   COMMENT 'Current department name',
    category_cd                 COMMENT 'Current category code',
    category_name               COMMENT 'Current category name',
    subcategory_cd              COMMENT 'Current subcategory code',
    supplier_id                 COMMENT 'Current primary supplier',
    unit_cost                   COMMENT 'Current landed unit cost in USD',
    list_price                  COMMENT 'Current regular shelf price in USD',
    store_name                  COMMENT 'Store name',
    store_format                COMMENT 'Store format',
    region_cd                   COMMENT 'Region code of the store',
    region_name                 COMMENT 'Region name of the store',
    district_cd                 COMMENT 'Sales district of the store',
    is_active                   COMMENT 'True when the store is open'
)
COMMENT 'Latest inventory snapshot per store and SKU with current product hierarchy and store attributes'
AS
SELECT
    f.store_sk,
    f.store_id,
    f.product_sk,
    f.sku_id,
    f.on_hand_qty,
    f.on_order_qty,
    f.in_transit_qty,
    f.reserved_qty,
    f.available_qty,
    f.safety_stock_qty,
    f.is_stockout,
    f.is_below_safety,
    f.inventory_value_cost,
    f.avg_daily_units_28d,
    f.days_of_supply,
    f.load_ts,
    f.snapshot_dt,
    p.product_name,
    p.brand,
    p.dept_cd,
    p.dept_name,
    p.category_cd,
    p.category_name,
    p.subcategory_cd,
    p.supplier_id,
    p.unit_cost,
    p.list_price,
    s.store_name,
    s.store_format,
    s.region_cd,
    s.region_name,
    s.district_cd,
    s.is_active
FROM synth_core.fact_inventory_daily f
JOIN (
    SELECT MAX(snapshot_dt) AS max_snapshot_dt
    FROM synth_core.fact_inventory_daily
) latest
  ON f.snapshot_dt = latest.max_snapshot_dt
JOIN synth_core.v_product_current p
  ON p.sku_id = f.sku_id
JOIN synth_core.dim_store s
  ON s.store_sk = f.store_sk;
