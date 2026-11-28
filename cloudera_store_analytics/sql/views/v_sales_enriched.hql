-- =====================================================================================================================
-- sql/views/v_sales_enriched.hql
--
-- Sales lines enriched with the product hierarchy (version valid at sale time), store attributes, the fiscal
-- calendar and the promotion mechanic. Hive view, also read by Spark jobs through the metastore.
--
--   joins    fact_sales_line  JOIN dim_product    ON product_sk   (SCD2 version key, hierarchy as of the sale)
--                             JOIN dim_store      ON store_sk     (SCD1)
--                             JOIN dim_date       ON date_sk
--                             LEFT JOIN dim_promotion ON promo_sk (most lines carry no promotion)
--
-- The inner joins drop lines whose product, store or date key could not be resolved (-1). Those lines are
-- counted by the DQ referential rules on fact_sales_line, reconciliation against POS totals must use the fact.
-- Always filter on sale_dt, the view does not prune partitions on date_sk or fiscal columns.
--
-- Readers: sql/marts/mart_weekly_category_performance.hql, sql/marts/mart_margin_summary.hql,
--          analytics/category_performance.py, analytics/margin_analysis.py, notebooks
--
-- Change history
--   2020-11-16  HVL  RDE-940   first version for the weekly category mart
--   2021-04-26  JDO  RDE-1150  allocated_txn_discount_amt exposed
--   2021-07-12  LCH  RDE-1277  currency_cd, fx_rate_to_usd and net_amt_usd exposed
--   2022-06-27  JDO  RDE-1733  is_late_arrival exposed
--   2023-04-03  HVL  RDE-2131  promo_type from dim_promotion for the promo share split in the margin mart
-- =====================================================================================================================

DROP VIEW IF EXISTS synth_core.v_sales_enriched;

CREATE VIEW synth_core.v_sales_enriched (
    sales_line_id               COMMENT 'Unique id of the sales line',
    txn_id                      COMMENT 'POS transaction id or webstore order number',
    line_nbr                    COMMENT 'Line number within the transaction',
    channel                     COMMENT 'Sales channel: STORE, WEB or APP',
    store_sk                    COMMENT 'Surrogate key of the selling or fulfilling store',
    store_id                    COMMENT 'Selling store, or fulfilling store or DC for online orders',
    product_sk                  COMMENT 'Surrogate key of the product version valid at sale time',
    sku_id                      COMMENT 'Item SKU',
    customer_sk                 COMMENT 'Surrogate key of the customer version, -1 for anonymous sales',
    loyalty_id                  COMMENT 'SynthRewards member id, null for anonymous sales',
    date_sk                     COMMENT 'Date key yyyymmdd of the business date',
    sale_ts                     COMMENT 'Receipt close time or order placement time',
    qty                         COMMENT 'Units sold, negative on return lines',
    unit_price                  COMMENT 'Unit price at time of sale, transaction currency',
    gross_amt                   COMMENT 'qty x unit_price, transaction currency',
    line_discount_amt           COMMENT 'Discount applied on the line, transaction currency',
    allocated_txn_discount_amt  COMMENT 'Share of the transaction level discount, transaction currency',
    net_amt                     COMMENT 'Net amount after all discounts, transaction currency',
    tax_amt                     COMMENT 'Sales tax of the line, transaction currency',
    unit_cost                   COMMENT 'Landed unit cost in USD',
    cost_amt                    COMMENT 'Cost of goods sold of the line',
    margin_amt                  COMMENT 'Gross margin of the line',
    promo_id                    COMMENT 'Promotion applied to the line, null when none',
    promo_sk                    COMMENT 'Surrogate key of the promotion',
    currency_cd                 COMMENT 'Transaction currency: USD or CAD',
    fx_rate_to_usd              COMMENT 'Rate from currency_cd to USD on the business date',
    net_amt_usd                 COMMENT 'net_amt converted to USD',
    is_return                   COMMENT 'True for return lines',
    is_late_arrival             COMMENT 'True when the line arrived after its business date had been built',
    source_system               COMMENT 'Source of the line: POS_STORELINE, ECOM_WEBSTORE or ECOM_APP',
    load_ts                     COMMENT 'Time the fact row was written',
    sale_dt                     COMMENT 'Business date of the sale (YYYY-MM-DD), partition of the fact',
    product_name                COMMENT 'Item description of the product version',
    brand                       COMMENT 'Brand name of the product version',
    dept_cd                     COMMENT 'Department code valid at sale time',
    dept_name                   COMMENT 'Department name valid at sale time',
    category_cd                 COMMENT 'Category code valid at sale time',
    category_name               COMMENT 'Category name valid at sale time',
    subcategory_cd              COMMENT 'Subcategory code valid at sale time',
    subcategory_name            COMMENT 'Subcategory name valid at sale time',
    private_label_flag          COMMENT 'True for SynthMart own brand items',
    store_name                  COMMENT 'Store name',
    store_format                COMMENT 'Store format: HYPER, SUPER, EXPRESS or ONLINE_DC',
    region_cd                   COMMENT 'Region code of the store',
    region_name                 COMMENT 'Region name of the store',
    district_cd                 COMMENT 'Sales district of the store',
    is_comparable               COMMENT 'True when the store is comparable today (not as of the sale)',
    fiscal_year                 COMMENT 'Fiscal year of the business date',
    fiscal_period               COMMENT 'Fiscal period 1 to 12 of the business date',
    fiscal_week                 COMMENT 'Fiscal week of the business date',
    fiscal_period_id            COMMENT 'Fiscal period label, for example FY2023P12',
    week_start_date             COMMENT 'Sunday that starts the retail week',
    is_holiday                  COMMENT 'True when the business date is a retail holiday',
    promo_type                  COMMENT 'Mechanic of the promotion, null when the line carries none'
)
COMMENT 'Sales lines with product hierarchy at sale time, store attributes, fiscal calendar and promotion mechanic'
AS
SELECT
    f.sales_line_id,
    f.txn_id,
    f.line_nbr,
    f.channel,
    f.store_sk,
    f.store_id,
    f.product_sk,
    f.sku_id,
    f.customer_sk,
    f.loyalty_id,
    f.date_sk,
    f.sale_ts,
    f.qty,
    f.unit_price,
    f.gross_amt,
    f.line_discount_amt,
    f.allocated_txn_discount_amt,
    f.net_amt,
    f.tax_amt,
    f.unit_cost,
    f.cost_amt,
    f.margin_amt,
    f.promo_id,
    f.promo_sk,
    f.currency_cd,
    f.fx_rate_to_usd,
    f.net_amt_usd,
    f.is_return,
    f.is_late_arrival,
    f.source_system,
    f.load_ts,
    f.sale_dt,
    p.product_name,
    p.brand,
    p.dept_cd,
    p.dept_name,
    p.category_cd,
    p.category_name,
    p.subcategory_cd,
    p.subcategory_name,
    p.private_label_flag,
    s.store_name,
    s.store_format,
    s.region_cd,
    s.region_name,
    s.district_cd,
    s.is_comparable,
    d.fiscal_year,
    d.fiscal_period,
    d.fiscal_week,
    d.fiscal_period_id,
    d.week_start_date,
    d.is_holiday,
    pr.promo_type
FROM synth_core.fact_sales_line f
JOIN synth_core.dim_product p
  ON p.product_sk = f.product_sk
JOIN synth_core.dim_store s
  ON s.store_sk = f.store_sk
JOIN synth_core.dim_date d
  ON d.date_sk = f.date_sk
LEFT JOIN synth_core.dim_promotion pr
  ON pr.promo_sk = f.promo_sk;
