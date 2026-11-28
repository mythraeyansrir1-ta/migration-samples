-- =====================================================================================================================
-- sql/ddl/mart/400_mart_tables.hql
--
-- Mart tables. Managed Parquet (snappy) in synth_mart, read by the reporting jobs, the Impala views and the JDBC
-- publishers. Impala serves the reporting tables, so every load is followed by a metadata refresh
-- (sql/maintenance/invalidate_refresh_impala.sql or common/impala_utils.refresh_table).
--
--   table                          partition                    writer
--   -----------------------------  ---------------------------  --------------------------------------------------------
--   daily_store_sales              sale_dt                      sql/marts/mart_daily_store_sales.hql
--   weekly_category_performance    week_start_dt                sql/marts/mart_weekly_category_performance.hql
--   customer_360                   snapshot_dt                  Customer360BuildJob, sql/marts/mart_customer_360.hql (legacy backfill)
--   customer_model_scores          score_dt, model_family       ChurnScoringJob, PropensityScoringJob, LegacyMllibPropensityJob
--   demand_forecast                forecast_run_dt              DemandForecastScoringJob
--   promo_effectiveness            promo_end_month              PromoEffectivenessJob, sql/marts/mart_promo_effectiveness.hql (history mode)
--   inventory_health               snapshot_dt                  InventoryHealthJob
--   margin_summary                 fiscal_period_id             sql/marts/mart_margin_summary.hql
--   market_basket_recommendations  period_id                    sql/marts/mart_market_basket_recommendations.hql (MarketBasketMartJob)
--   exec_kpi_dashboard             report_dt                    ExecKpiBuildJob
--
-- Conventions: amounts in USD, columns ending in _pct hold percent values (31.25 means 31.25%) to match
-- business.kpi_targets, *_rate columns are fractions between 0 and 1.
--
-- Change history
--   2020-11-16  HVL  RDE-940   daily_store_sales and weekly_category_performance
--   2021-02-01  HVL  RDE-1030  margin_summary for the finance period close
--   2021-05-24  ORF  RDE-1201  exec_kpi_dashboard
--   2021-07-26  KMB  RDE-1290  customer_model_scores and customer_360
--   2021-10-11  RBW  RDE-1444  demand_forecast and inventory_health
--   2022-04-04  TNG  RDE-1650  promo_effectiveness
--   2022-05-02  TNG  RDE-1688  market_basket_recommendations
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
--   2023-03-13  HVL  RDE-2110  daily_store_sales ly_net_amt and yoy_growth_pct on the 364 day comparable date
--   2024-01-08  ORF  RDE-2388  exec_kpi_dashboard.kpi_detail map
--   2024-08-19  KMB  RDE-2531  customer_model_scores.is_champion for challenger shadow scoring
-- =====================================================================================================================

USE synth_mart;

-- ---------------------------------------------------------------------------------------------------------------------
-- daily_store_sales
--   Grain    : one row per store, channel and business date
--   Readers  : v_store_sales_wow, reporting/daily_sales_report.py, sql/marts/mart_exec_kpi_dashboard.hql,
--              sql/marts/impala_daily_flash_sales.sql
--   Notes    : the HQL load rewrites the last late_arrival_window_days (7) partitions every night.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.daily_store_sales (
    store_id                    STRING          COMMENT 'Store id',
    store_name                  STRING          COMMENT 'Store name',
    region_cd                   STRING          COMMENT 'Region code: R01, R02, R03, R04 or ONL',
    district_cd                 STRING          COMMENT 'Sales district',
    store_format                STRING          COMMENT 'Store format: HYPER, SUPER, EXPRESS or ONLINE_DC',
    channel                     STRING          COMMENT 'Sales channel: STORE, WEB or APP',
    txn_count                   BIGINT          COMMENT 'Sales transactions (returns excluded)',
    unit_count                  BIGINT          COMMENT 'Units sold',
    gross_amt                   DECIMAL(18,2)   COMMENT 'Gross sales in USD before discounts',
    discount_amt                DECIMAL(18,2)   COMMENT 'Line and transaction discounts in USD',
    net_amt                     DECIMAL(18,2)   COMMENT 'Net sales in USD after discounts',
    tax_amt                     DECIMAL(18,2)   COMMENT 'Sales tax in USD',
    cost_amt                    DECIMAL(18,2)   COMMENT 'Cost of goods sold in USD',
    margin_amt                  DECIMAL(18,2)   COMMENT 'Gross margin in USD',
    margin_pct                  DECIMAL(9,4)    COMMENT 'margin_amt over net_amt in percent',
    return_amt                  DECIMAL(18,2)   COMMENT 'Refunds in USD of returns accepted on the date',
    net_after_returns_amt       DECIMAL(18,2)   COMMENT 'net_amt minus return_amt',
    avg_ticket                  DECIMAL(18,2)   COMMENT 'net_amt divided by txn_count',
    loyalty_txn_pct             DECIMAL(9,4)    COMMENT 'Share of transactions with a loyalty id in percent',
    promo_sales_pct             DECIMAL(9,4)    COMMENT 'Share of net sales from promoted lines in percent',
    ly_net_amt                  DECIMAL(18,2)   COMMENT 'Net sales of the comparable date last year (sale_dt minus 364 days)',
    yoy_growth_pct              DECIMAL(9,4)    COMMENT 'Growth of net_amt against ly_net_amt in percent, null without last year sales',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily sales, margin and returns per store and channel with comparable last year sales'
PARTITIONED BY (
    sale_dt                     STRING          COMMENT 'Business date (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- weekly_category_performance
--   Grain    : one row per category, region, channel and retail week
--   Readers  : analytics/category_performance.py, sql/marts/mart_exec_kpi_dashboard.hql
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.weekly_category_performance (
    dept_cd                     STRING          COMMENT 'Department code',
    dept_name                   STRING          COMMENT 'Department name',
    category_cd                 STRING          COMMENT 'Category code',
    category_name               STRING          COMMENT 'Category name',
    region_cd                   STRING          COMMENT 'Region code',
    channel                     STRING          COMMENT 'Sales channel: STORE, WEB or APP',
    net_amt                     DECIMAL(18,2)   COMMENT 'Net sales in USD of the week',
    units                       BIGINT          COMMENT 'Units sold in the week',
    margin_amt                  DECIMAL(18,2)   COMMENT 'Gross margin in USD',
    margin_pct                  DECIMAL(9,4)    COMMENT 'margin_amt over net_amt in percent',
    promo_net_amt               DECIMAL(18,2)   COMMENT 'Net sales of promoted lines in USD',
    promo_share_pct             DECIMAL(9,4)    COMMENT 'promo_net_amt over net_amt in percent',
    return_amt                  DECIMAL(18,2)   COMMENT 'Refunds in USD for the category in the week',
    return_rate                 DECIMAL(9,4)    COMMENT 'return_amt over net_amt, fraction',
    stockout_rate               DECIMAL(9,4)    COMMENT 'Share of store x SKU x day positions of the category out of stock, fraction',
    net_amt_rank_in_dept        INT             COMMENT 'Rank of the category by net_amt within its department, region and channel',
    share_of_dept_pct           DECIMAL(9,4)    COMMENT 'Share of the department net sales in percent',
    wow_growth_pct              DECIMAL(9,4)    COMMENT 'Net sales growth against the previous week in percent',
    yoy_growth_pct              DECIMAL(9,4)    COMMENT 'Net sales growth against the same retail week last year in percent',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Weekly category performance per region and channel with ranks, shares and growth rates'
PARTITIONED BY (
    week_start_dt               STRING          COMMENT 'Sunday that starts the retail week (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_360
--   Grain    : one row per current customer and snapshot date (~40M rows per partition)
--   Readers  : reporting/customer_insights_report.py, reporting/jdbc_report_publisher.py (crm.customer_360_extract),
--              sql/marts/mart_exec_kpi_dashboard.hql
--   Notes    : no names or contact data, only pseudonymous ids. Consent is applied when the extract is published,
--              marketing_opt_in is kept so the CRM side can audit it.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.customer_360 (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the current customer version',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    customer_ref                STRING          COMMENT 'CRM customer reference',
    age_band                    STRING          COMMENT 'Age band: 18-24 to 65+ or UNKNOWN',
    gender_cd                   STRING          COMMENT 'Self declared gender: F, M, X or U',
    region_cd                   STRING          COMMENT 'Region of the home address',
    preferred_store_id          STRING          COMMENT 'Home store chosen by the member',
    loyalty_tier                STRING          COMMENT 'Loyalty tier: BASIC, SILVER, GOLD or PLATINUM',
    enrollment_date             DATE            COMMENT 'SynthRewards enrollment date',
    tenure_days                 INT             COMMENT 'Days since the first purchase',
    rfm_segment                 STRING          COMMENT 'RFM segment of the latest RFM snapshot',
    r_score                     INT             COMMENT 'Recency score 1 to 5',
    f_score                     INT             COMMENT 'Frequency score 1 to 5',
    m_score                     INT             COMMENT 'Monetary score 1 to 5',
    monetary_365d               DECIMAL(18,2)   COMMENT 'Net sales in USD over the last 365 days',
    frequency_365d              INT             COMMENT 'Purchase transactions over the last 365 days',
    preferred_channel           STRING          COMMENT 'Channel with the highest share of net sales',
    top_category_cd             STRING          COMMENT 'Category with the highest share of net sales',
    promo_purchase_ratio        DECIMAL(7,4)    COMMENT 'Share of purchased lines that carried a promotion, fraction',
    return_rate_365d            DECIMAL(7,4)    COMMENT 'Returned units over purchased units, fraction',
    web_conversion_rate_90d     DECIMAL(7,4)    COMMENT 'Sessions with a purchase over all sessions in 90 days, fraction',
    cart_abandon_rate_30d       DECIMAL(7,4)    COMMENT 'Abandoned carts over carts in 30 days, fraction',
    points_balance              BIGINT          COMMENT 'Loyalty points balance',
    predicted_ltv_36m           DECIMAL(18,2)   COMMENT 'Predicted customer value in USD over the next 36 months',
    ltv_decile                  INT             COMMENT 'Decile of predicted_ltv_36m, 10 is the highest',
    churn_score                 DOUBLE          COMMENT 'Churn probability 0 to 1 from the champion churn model',
    churn_risk_band             STRING          COMMENT 'Churn risk band: LOW, MEDIUM, HIGH or CRITICAL',
    propensity_top_category     STRING          COMMENT 'Department with the highest purchase propensity',
    propensity_top_score        DOUBLE          COMMENT 'Propensity score 0 to 1 of propensity_top_category',
    customer_segment            STRING          COMMENT 'Marketing segment derived from RFM segment, value and churn risk',
    marketing_opt_in            BOOLEAN         COMMENT 'Marketing consent of the current customer version',
    next_best_action            STRING          COMMENT 'Next best action code chosen by the customer 360 rules',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Customer 360 snapshot combining profile, RFM, behaviour, LTV and model scores with the next best action'
PARTITIONED BY (
    snapshot_dt                 STRING          COMMENT 'Snapshot date (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_model_scores
--   Grain    : one row per customer, model version and score date within a model family
--   Readers  : analytics/customer_360_builder.py, sql/marts/mart_customer_360.hql, monitoring/model_drift_monitor.py,
--              scoring/champion_challenger.py, scoring/score_publisher.py, reporting/customer_insights_report.py
--   Notes    : model_family is churn, propensity or propensity_legacy. Challenger versions are scored in shadow
--              mode next to the champion (is_champion = false) and never published to CRM.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.customer_model_scores (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the scored customer version',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id',
    model_name                  STRING          COMMENT 'Model name as registered in config/models.yaml, for example churn_gbt',
    model_version               STRING          COMMENT 'Model version used for the score, for example 4.2.0',
    score                       DOUBLE          COMMENT 'Calibrated score 0 to 1, highest class score for multi class models',
    score_band                  STRING          COMMENT 'Score band from the model score_bands: LOW, MEDIUM, HIGH or CRITICAL',
    score_details               MAP<STRING,DOUBLE> COMMENT 'Per class scores of multi class models, raw and calibrated score for binary models',
    top_drivers                 ARRAY<STRUCT<feature:STRING,contribution:DOUBLE>> COMMENT 'Features contributing most to the score with their contribution',
    is_champion                 BOOLEAN         COMMENT 'True for the champion version, false for challenger shadow scores',
    scored_ts                   TIMESTAMP       COMMENT 'Time the scoring job produced the score',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Customer level model scores per model family, champion and challenger versions'
PARTITIONED BY (
    score_dt                    STRING          COMMENT 'Scoring date (YYYY-MM-DD)',
    model_family                STRING          COMMENT 'Model family: churn, propensity or propensity_legacy'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- demand_forecast
--   Grain    : one row per SKU, store, forecast run and forecast week (horizon 1 to 8 weeks)
--   Readers  : analytics/inventory_health.py, analytics/replenishment_analysis.py,
--              sql/marts/mart_demand_forecast_accuracy.hql, monitoring/model_drift_monitor.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.demand_forecast (
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version at forecast time',
    sku_id                      STRING          COMMENT 'Item SKU',
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store',
    store_id                    STRING          COMMENT 'Store id',
    forecast_week_start_dt      STRING          COMMENT 'Sunday of the forecast week (YYYY-MM-DD)',
    horizon_week                INT             COMMENT 'Weeks ahead of the forecast run, 1 to 8',
    forecast_units              DOUBLE          COMMENT 'Point forecast of units sold in the week',
    forecast_lower              DOUBLE          COMMENT 'Lower bound of the prediction interval',
    forecast_upper              DOUBLE          COMMENT 'Upper bound of the prediction interval',
    price_adjustment_factor     DOUBLE          COMMENT 'Multiplier for planned price changes from the elasticity estimate, 1.0 without change',
    model_name                  STRING          COMMENT 'Forecast model name, for example demand_gbt',
    model_version               STRING          COMMENT 'Forecast model version',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Weekly unit demand forecast per SKU and store for the next 8 weeks'
PARTITIONED BY (
    forecast_run_dt             STRING          COMMENT 'Date of the forecast run (YYYY-MM-DD), weekly on Sunday'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- promo_effectiveness
--   Grain    : one row per promotion, category and region
--   Readers  : reporting/promo_report.py, sql/marts/mart_exec_kpi_dashboard.hql
--   Notes    : the Spark job scores promotions that ended in the last weeks, the Hive history mode rebuilds all
--              months (18 to 22 hours, heavy_jobs.yaml promo_effectiveness_history). Both write whole months.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.promo_effectiveness (
    promo_id                    STRING          COMMENT 'Promotion id',
    promo_name                  STRING          COMMENT 'Marketing name of the promotion',
    promo_type                  STRING          COMMENT 'Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER',
    category_cd                 STRING          COMMENT 'Category of the promoted SKUs',
    region_cd                   STRING          COMMENT 'Region code',
    promo_days                  INT             COMMENT 'Days the promotion ran in the region',
    baseline_units              DOUBLE          COMMENT 'Expected units without the promotion (pre period baseline, seasonality adjusted)',
    promo_units                 BIGINT          COMMENT 'Units sold during the promotion',
    incremental_units           DOUBLE          COMMENT 'promo_units minus baseline_units',
    uplift_pct                  DOUBLE          COMMENT 'incremental_units over baseline_units in percent',
    baseline_net_amt            DECIMAL(18,2)   COMMENT 'Expected net sales in USD without the promotion',
    promo_net_amt               DECIMAL(18,2)   COMMENT 'Net sales in USD during the promotion',
    incremental_net_amt         DECIMAL(18,2)   COMMENT 'promo_net_amt minus baseline_net_amt',
    incremental_margin_amt      DECIMAL(18,2)   COMMENT 'Incremental gross margin in USD',
    discount_cost_amt           DECIMAL(18,2)   COMMENT 'Discount given away in USD (regular minus effective price times units)',
    supplier_funding_amt        DECIMAL(18,2)   COMMENT 'Supplier co-funding of the discount in USD',
    roi                         DOUBLE          COMMENT 'Return on the net discount investment of the promotion',
    halo_net_amt                DECIMAL(18,2)   COMMENT 'Incremental net sales of related non promoted SKUs',
    cannibalization_net_amt     DECIMAL(18,2)   COMMENT 'Net sales lost by substitute SKUs during the promotion',
    post_promo_dip_pct          DOUBLE          COMMENT 'Drop of units after the promotion against baseline in percent',
    avg_elasticity              DOUBLE          COMMENT 'Average own price elasticity of the promoted SKUs',
    effectiveness_band          STRING          COMMENT 'Effectiveness band from roi and uplift',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Promotion effectiveness per promotion, category and region: uplift, halo, cannibalization and ROI'
PARTITIONED BY (
    promo_end_month             STRING          COMMENT 'Month the promotion ended (YYYY-MM)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- inventory_health
--   Grain    : one row per store, SKU and snapshot date for ranged SKUs
--   Readers  : reporting/inventory_exception_report.py, sql/marts/impala_inventory_exceptions.sql,
--              sql/marts/mart_exec_kpi_dashboard.hql
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.inventory_health (
    store_id                    STRING          COMMENT 'Store id',
    sku_id                      STRING          COMMENT 'Item SKU',
    category_cd                 STRING          COMMENT 'Category of the SKU',
    abc_class                   STRING          COMMENT 'ABC class by cumulative sales share: A, B or C',
    xyz_class                   STRING          COMMENT 'XYZ class by demand variability: X, Y or Z',
    on_hand_qty                 INT             COMMENT 'Units on hand',
    available_qty               INT             COMMENT 'Sellable units',
    days_of_supply              DECIMAL(10,2)   COMMENT 'Days the available stock lasts at the trailing sales rate',
    forecast_units_next_4w      DOUBLE          COMMENT 'Forecast units for the next 4 weeks',
    projected_stockout_date     DATE            COMMENT 'Date the stock runs out at forecast demand, null beyond the horizon',
    stockout_risk_band          STRING          COMMENT 'Stockout risk band: LOW, MEDIUM, HIGH or CRITICAL',
    overstock_flag              BOOLEAN         COMMENT 'True when stock covers far more than the forecast horizon',
    aged_inventory_flag         BOOLEAN         COMMENT 'True when the stock did not move for a long period',
    reorder_point               INT             COMMENT 'Reorder point in units (lead time demand plus safety stock)',
    recommended_order_qty       INT             COMMENT 'Recommended order quantity in units, rounded to the supplier minimum',
    supplier_id                 STRING          COMMENT 'Primary supplier of the SKU',
    supplier_lead_time_days     INT             COMMENT 'Supplier lead time in days',
    avg_fill_rate_90d           DECIMAL(7,4)    COMMENT 'Received over shipped units in 90 days, fraction',
    late_shipment_rate_90d      DECIMAL(7,4)    COMMENT 'Share of shipments arriving late in 90 days, fraction',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Daily inventory health per store and SKU: classification, stockout risk, overstock and reorder advice'
PARTITIONED BY (
    snapshot_dt                 STRING          COMMENT 'Inventory snapshot date (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- margin_summary
--   Grain    : one row per region, store format, category, channel and fiscal period
--   Readers  : analytics/margin_analysis.py, reporting/finance_margin_report.py, sql/marts/mart_exec_kpi_dashboard.hql
--   Notes    : written at fiscal period end, finance freezes a period after the close, reruns need their approval.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.margin_summary (
    region_cd                   STRING          COMMENT 'Region code',
    store_format                STRING          COMMENT 'Store format',
    dept_cd                     STRING          COMMENT 'Department code',
    category_cd                 STRING          COMMENT 'Category code',
    channel                     STRING          COMMENT 'Sales channel: STORE, WEB or APP',
    gross_sales_amt             DECIMAL(18,2)   COMMENT 'Gross sales in USD before discounts',
    discount_amt                DECIMAL(18,2)   COMMENT 'Discounts in USD',
    net_sales_amt               DECIMAL(18,2)   COMMENT 'Net sales in USD',
    returns_amt                 DECIMAL(18,2)   COMMENT 'Refunds in USD',
    cogs_amt                    DECIMAL(18,2)   COMMENT 'Cost of goods sold in USD',
    gross_margin_amt            DECIMAL(18,2)   COMMENT 'Gross margin in USD after returns',
    gross_margin_pct            DECIMAL(9,4)    COMMENT 'gross_margin_amt over net_sales_amt in percent',
    promo_funding_amt           DECIMAL(18,2)   COMMENT 'Supplier promotion funding attributed to the period in USD',
    shrink_proxy_amt            DECIMAL(18,2)   COMMENT 'Shrink estimate in USD from unexplained inventory losses',
    net_margin_amt              DECIMAL(18,2)   COMMENT 'gross_margin_amt plus promo_funding_amt minus shrink_proxy_amt',
    net_margin_pct              DECIMAL(9,4)    COMMENT 'net_margin_amt over net_sales_amt in percent',
    ly_net_margin_pct           DECIMAL(9,4)    COMMENT 'net_margin_pct of the same fiscal period last year',
    margin_bps_change           INT             COMMENT 'Change of net_margin_pct against last year in basis points',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Fiscal period margin bridge by region, store format, category and channel for finance'
PARTITIONED BY (
    fiscal_period_id            STRING          COMMENT 'Fiscal period label, for example FY2023P12'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- market_basket_recommendations
--   Grain    : one row per store cluster, anchor SKU and recommendation rank (top N per anchor)
--   Readers  : reporting/jdbc_report_publisher.py (ecom.product_recommendations)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.market_basket_recommendations (
    store_cluster_id            INT             COMMENT 'Store cluster the recommendation applies to',
    sku_id                      STRING          COMMENT 'Anchor SKU (already in the basket)',
    product_name                STRING          COMMENT 'Current name of the anchor SKU',
    recommended_sku             STRING          COMMENT 'Recommended SKU',
    recommended_product_name    STRING          COMMENT 'Current name of the recommended SKU',
    rec_rank                    INT             COMMENT 'Rank of the recommendation for the anchor, 1 is the strongest',
    lift                        DOUBLE          COMMENT 'Lift of the underlying association rule',
    confidence                  DOUBLE          COMMENT 'Confidence of the underlying association rule',
    support                     DOUBLE          COMMENT 'Support of the underlying association rule',
    same_category_flag          BOOLEAN         COMMENT 'True when both SKUs belong to the same category',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Top N product recommendations per anchor SKU and store cluster from basket affinity'
PARTITIONED BY (
    period_id                   STRING          COMMENT 'Fiscal period label of the basket window, for example FY2023P12'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- exec_kpi_dashboard
--   Grain    : one row per KPI, region (or ALL) and channel (or ALL) and report date
--   Readers  : v_exec_kpi_latest, reporting/exec_dashboard_export.py
--   Notes    : kpi_detail cannot be read through Impala views (complex type), exports read it from this table.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_mart.exec_kpi_dashboard (
    kpi_group                   STRING          COMMENT 'KPI group, for example SALES, MARGIN, CUSTOMER or INVENTORY',
    kpi_name                    STRING          COMMENT 'KPI code, for example net_sales_growth_pct',
    region_cd                   STRING          COMMENT 'Region code, ALL for the chain total',
    channel                     STRING          COMMENT 'Sales channel, ALL for the channel total',
    kpi_value                   DOUBLE          COMMENT 'KPI value for the report date',
    kpi_value_ly                DOUBLE          COMMENT 'KPI value of the comparable date last year',
    kpi_target                  DOUBLE          COMMENT 'Target from business.kpi_targets',
    variance_to_target_pct      DOUBLE          COMMENT 'Variance of kpi_value against kpi_target in percent',
    yoy_change_pct              DOUBLE          COMMENT 'Change of kpi_value against kpi_value_ly in percent',
    status_rag                  STRING          COMMENT 'Status against target: GREEN, AMBER or RED',
    kpi_detail                  MAP<STRING,STRING> COMMENT 'Context of the KPI value (numerator, denominator, drill down keys)',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Executive KPI scorecard per report date with targets, last year values and RAG status'
PARTITIONED BY (
    report_dt                   STRING          COMMENT 'Report date (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- RDE-1734: tables served through Impala, picked up by the Tableau metadata crawler
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_mart.daily_store_sales SET TBLPROPERTIES ('synthmart.serving'='impala');
ALTER TABLE synth_mart.weekly_category_performance SET TBLPROPERTIES ('synthmart.serving'='impala');
ALTER TABLE synth_mart.inventory_health SET TBLPROPERTIES ('synthmart.serving'='impala');
ALTER TABLE synth_mart.margin_summary SET TBLPROPERTIES ('synthmart.serving'='impala');
ALTER TABLE synth_mart.exec_kpi_dashboard SET TBLPROPERTIES ('synthmart.serving'='impala');

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_mart.customer_360 SET TBLPROPERTIES ('synthmart.pii'='pseudonymous');
ALTER TABLE synth_mart.customer_model_scores SET TBLPROPERTIES ('synthmart.pii'='pseudonymous');
