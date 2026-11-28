-- =====================================================================================================================
-- sql/views/v_product_current.hql
--
-- Current version of every SKU in dim_product (SCD2), i.e. today's hierarchy, cost and price.
-- Use dim_product joined on product_sk when the hierarchy valid at sale time is needed (v_sales_enriched does).
--
-- Readers: features/basket_affinity.py, features/price_elasticity.py, features/product_demand_features.py,
--          features/customer_behavior.py, analytics/inventory_health.py, analytics/promo_effectiveness.py,
--          analytics/return_rate_analysis.py, sql/marts/mart_market_basket_recommendations.hql,
--          v_inventory_position_latest
--
-- Change history
--   2020-03-09  JDO  RDE-570   first version with the move of dim_product to SCD2
--   2021-03-22  TNG  RDE-1098  attributes map exposed for the basket features
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_core.v_product_current;

CREATE VIEW synth_core.v_product_current (
    product_sk                  COMMENT 'Surrogate key of the current product version',
    sku_id                      COMMENT 'Item SKU, business key',
    upc                         COMMENT 'Primary UPC, 12 digits',
    product_name                COMMENT 'Current item description',
    brand                       COMMENT 'Current brand name',
    dept_cd                     COMMENT 'Current department code',
    dept_name                   COMMENT 'Current department name',
    category_cd                 COMMENT 'Current category code',
    category_name               COMMENT 'Current category name',
    subcategory_cd              COMMENT 'Current subcategory code',
    subcategory_name            COMMENT 'Current subcategory name',
    supplier_id                 COMMENT 'Current primary supplier',
    unit_cost                   COMMENT 'Current landed unit cost in USD',
    list_price                  COMMENT 'Current regular chain-wide shelf price in USD',
    private_label_flag          COMMENT 'True for SynthMart own brand items',
    attributes                  COMMENT 'Current item attributes',
    scd_hash                    COMMENT 'Hash of the tracked attributes',
    effective_start_ts          COMMENT 'Start of validity of the current version',
    effective_end_ts            COMMENT 'End of validity, 9999-12-31 23:59:59',
    is_current                  COMMENT 'Always true in this view',
    load_ts                     COMMENT 'Time the dimension row was written'
)
COMMENT 'Current version of every product from dim_product, one row per SKU'
AS
SELECT
    p.product_sk,
    p.sku_id,
    p.upc,
    p.product_name,
    p.brand,
    p.dept_cd,
    p.dept_name,
    p.category_cd,
    p.category_name,
    p.subcategory_cd,
    p.subcategory_name,
    p.supplier_id,
    p.unit_cost,
    p.list_price,
    p.private_label_flag,
    p.attributes,
    p.scd_hash,
    p.effective_start_ts,
    p.effective_end_ts,
    p.is_current,
    p.load_ts
FROM synth_core.dim_product p
WHERE p.is_current = true;
