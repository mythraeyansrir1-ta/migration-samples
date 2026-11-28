-- =====================================================================================================================
-- sql/ddl/core/200_core_dimensions.hql
--
-- Conformed dimensions of the core layer. External Parquet (snappy) under /data/synthmart/warehouse/core/<table>,
-- see docs/adr/ADR-001-external-parquet-core-tables.md and docs/adr/ADR-002-scd2-dimension-strategy.md.
--
--   dimension       type     writer (engineering/core)                                   surrogate key
--   --------------  -------  ----------------------------------------------------------  ---------------------------
--   dim_date        static   DimDateBuildJob (dim_date_builder.py),                      date_sk = yyyymmdd
--                            legacy duplicate sql/maintenance/rebuild_dim_date.hql
--   dim_store       SCD1     DimStoreBuildJob (dim_store_builder.py)                     store_sk, stable per store_id
--   dim_product     SCD2     DimProductScd2Job (dim_product_scd2.py)                     product_sk, one per version
--   dim_customer    SCD2     DimCustomerScd2Job (dim_customer_scd2.py)                   customer_sk, one per version
--   dim_supplier    SCD1     DimSupplierBuildJob (dim_supplier_builder.py, ERP JDBC)     supplier_sk
--   dim_promotion   SCD1     DimPromotionBuildJob (dim_promotion_builder.py)             promo_sk
--
-- SCD2 conventions: the current version of a business key has is_current = true and
-- effective_end_ts = 9999-12-31 23:59:59. Fact builders resolve product_sk and customer_sk as of the sale
-- timestamp and write -1 (UNKNOWN_SK) when no version matches, so joins from facts that must keep every row
-- have to be outer joins. Surrogate keys are never reused, a full rebuild keeps the existing keys.
--
-- Change history
--   2019-06-10  JDO  RDE-188   dim_date, dim_store and dim_product (SCD1 at the time)
--   2019-08-26  JDO  RDE-266   dim_customer
--   2020-03-09  JDO  RDE-570   dim_product and dim_customer moved to SCD2 (ADR-002)
--   2020-12-07  RBW  RDE-981   dim_supplier from the ERP supplier master
--   2021-01-25  DZE  RDE-1015  CDH 6.3: tables recreated as EXTERNAL under /data/synthmart/warehouse/core
--   2021-02-15  SPN  RDE-1044  dim_promotion
--   2021-06-21  JDO  RDE-1240  dim_customer bucketed by loyalty_id (64 buckets) for the Hive customer 360 backfill
--   2021-08-09  JDO  RDE-1316  dim_customer.is_deleted for CRM deletes. Definition recreated with the column ahead
--                              of load_ts, files written before the change read it as NULL
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
--   2023-11-20  KMB  RDE-2341  dim_store.is_comparable recomputed per fiscal period (comparable_store_min_periods)
-- =====================================================================================================================

USE synth_core;

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_date
--   Grain    : one row per calendar date, 2015-01-01 to 2030-12-31
--   Readers  : nearly every fact build, feature job and mart
--   Notes    : 4-5-4 retail calendar, weeks start on Sunday, fiscal year N starts on the Sunday closest to
--              February 1 of year N. In 53 week years (FY2023: 2023-01-29 to 2024-02-03) the extra week belongs to
--              period 12. Holidays come from features/holiday_calendar.py, the legacy HQL rebuild only knows the
--              2019 holiday list.
--   Check    : FY2023 periods (start .. end, weeks), handy when a fiscal report looks off by a week
--                P1  2023-01-29 .. 2023-02-25  4     P5  2023-05-28 .. 2023-07-01  5     P9  2023-10-01 .. 2023-10-28  4
--                P2  2023-02-26 .. 2023-04-01  5     P6  2023-07-02 .. 2023-07-29  4     P10 2023-10-29 .. 2023-11-25  4
--                P3  2023-04-02 .. 2023-04-29  4     P7  2023-07-30 .. 2023-08-26  4     P11 2023-11-26 .. 2023-12-30  5
--                P4  2023-04-30 .. 2023-05-27  4     P8  2023-08-27 .. 2023-09-30  5     P12 2023-12-31 .. 2024-02-03  5
--              2024-01-15 is FY2023, P12, fiscal week 51. FY2022 starts 2022-01-30, FY2024 starts 2024-02-04.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_date (
    date_sk                     INT             COMMENT 'Surrogate key, the date as integer yyyymmdd (20240115)',
    calendar_date               DATE            COMMENT 'Calendar date',
    day_of_week                 INT             COMMENT 'Day number in the retail week: 1 Sunday to 7 Saturday',
    day_name                    STRING          COMMENT 'English day name, for example Monday',
    is_weekend                  BOOLEAN         COMMENT 'True on Saturday and Sunday',
    week_start_date             DATE            COMMENT 'Sunday that starts the retail week of the date',
    month_start_date            DATE            COMMENT 'First day of the calendar month',
    fiscal_year                 INT             COMMENT 'Fiscal year, FY N starts on the Sunday closest to February 1 of calendar year N',
    fiscal_quarter              INT             COMMENT 'Fiscal quarter 1 to 4, three fiscal periods each',
    fiscal_period               INT             COMMENT 'Fiscal period 1 to 12 in a 4-5-4 week pattern, period 12 has 5 weeks in 53 week years',
    fiscal_week                 INT             COMMENT 'Week of the fiscal year, 1 to 52 or 53',
    fiscal_period_id            STRING          COMMENT 'Fiscal period label FY + year + P + 2 digit period, for example FY2023P12',
    fiscal_period_start_date    DATE            COMMENT 'First day (a Sunday) of the fiscal period',
    fiscal_period_end_date      DATE            COMMENT 'Last day (a Saturday) of the fiscal period',
    is_fiscal_period_end        BOOLEAN         COMMENT 'True on the last day of a fiscal period, gates the period end jobs',
    holiday_name                STRING          COMMENT 'Retail holiday or trading event on the date, null on ordinary days',
    is_holiday                  BOOLEAN         COMMENT 'True when holiday_name is set',
    season_cd                   STRING          COMMENT 'Merchandising season of the date',
    same_day_ly_date            DATE            COMMENT 'Comparable date last year, calendar_date minus 364 days (same weekday)',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Calendar and 4-5-4 fiscal calendar dimension, one row per date'
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_date'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='0'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_store
--   Grain    : one row per store_id (SCD1, attributes overwritten), closed stores are kept with close_date set
--   Readers  : fact builders, v_sales_enriched, v_inventory_position_latest, store features, marts
--   Notes    : is_comparable follows business.comparable_store_min_periods (13 full fiscal periods open) and is
--              recomputed on every load, so comp sales of a past period must be computed with the flag of that
--              period from store_performance_features, not with this column.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_store (
    store_sk                    BIGINT          COMMENT 'Surrogate key of the store, stable for a store_id across reloads',
    store_id                    STRING          COMMENT 'Store id, S + 4 digits, business key (S0900 is the online fulfilment DC)',
    store_name                  STRING          COMMENT 'Store name as maintained in the ERP',
    store_format                STRING          COMMENT 'Store format: HYPER, SUPER, EXPRESS or ONLINE_DC',
    region_cd                   STRING          COMMENT 'Region code: R01, R02, R03, R04 or ONL',
    region_name                 STRING          COMMENT 'Region name: Harbor, Prairie, Summit, Coastal or Online',
    district_cd                 STRING          COMMENT 'Sales district, DS + 3 digits',
    address                     STRUCT<line1:STRING,city:STRING,state_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Postal address of the store, state_cd is the state or province',
    geo                         STRUCT<latitude:DOUBLE,longitude:DOUBLE> COMMENT 'Store coordinates in decimal degrees',
    open_date                   DATE            COMMENT 'Opening date of the store',
    close_date                  DATE            COMMENT 'Closing date of the store, null while open',
    sq_footage                  INT             COMMENT 'Selling area in square feet',
    timezone                    STRING          COMMENT 'Time zone of the store (IANA name)',
    currency_cd                 STRING          COMMENT 'Store currency: USD, or CAD for the Canadian stores of region R04',
    is_active                   BOOLEAN         COMMENT 'True when the store is open on the load date',
    is_comparable               BOOLEAN         COMMENT 'True when the store has been open for at least 13 full fiscal periods',
    scd_hash                    STRING          COMMENT 'Hash of the store attributes, used to detect changes on reload',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Store dimension (SCD1) built from the ERP store master, one row per store'
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_store'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='1'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_product
--   Grain    : one row per sku_id and version (SCD2 on name, brand, hierarchy, supplier, cost, price, attributes)
--   Readers  : v_product_current, fact builders (product_sk as of the sale), features, marts
--   Notes    : hierarchy moves (an item re-classed to another category) create a new version, so category
--              reporting by product_sk shows the hierarchy valid at sale time. v_product_current shows today.
--   Joins    : as of sale     fact.product_sk = dim_product.product_sk
--              as of today    fact.sku_id = v_product_current.sku_id
--              as of a date   sku_id = sku_id AND ts >= effective_start_ts AND ts < effective_end_ts (Spark only,
--                             Hive 2.1 needs the range predicate in the WHERE clause)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_product (
    product_sk                  BIGINT          COMMENT 'Surrogate key of the product version',
    sku_id                      STRING          COMMENT 'Item SKU, SKU + 7 digits, business key',
    upc                         STRING          COMMENT 'Primary UPC of the item, 12 digits',
    product_name                STRING          COMMENT 'Item description',
    brand                       STRING          COMMENT 'Brand name, SynthMart Select for private label items',
    dept_cd                     STRING          COMMENT 'Department code D10 to D80',
    dept_name                   STRING          COMMENT 'Department name',
    category_cd                 STRING          COMMENT 'Category code C + 4 digits',
    category_name               STRING          COMMENT 'Category name',
    subcategory_cd              STRING          COMMENT 'Subcategory code S + 6 digits',
    subcategory_name            STRING          COMMENT 'Subcategory name',
    supplier_id                 STRING          COMMENT 'Primary supplier, SUP + 5 digits',
    unit_cost                   DECIMAL(18,4)   COMMENT 'Landed unit cost in USD valid for this version',
    list_price                  DECIMAL(18,2)   COMMENT 'Regular chain-wide shelf price in USD valid for this version',
    private_label_flag          BOOLEAN         COMMENT 'True for SynthMart own brand items',
    attributes                  MAP<STRING,STRING> COMMENT 'Item attributes (size, colour, flavour, organic)',
    scd_hash                    STRING          COMMENT 'Hash of the tracked attributes of the version',
    effective_start_ts          TIMESTAMP       COMMENT 'Start of validity of the version',
    effective_end_ts            TIMESTAMP       COMMENT 'End of validity of the version, 9999-12-31 23:59:59 for the current one',
    is_current                  BOOLEAN         COMMENT 'True for the current version of the SKU',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Product dimension (SCD2) with the merchandise hierarchy, one row per SKU version'
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_product'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='2'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_customer
--   Grain    : one row per customer_ref and version (SCD2), CRM deletes close the version and set is_deleted
--   Readers  : v_customer_current, fact builders (customer_sk lookup by loyalty_id as of the sale)
--   Notes    : bucketed and sorted by loyalty_id for the sort merge bucket join of sql/marts/mart_customer_360.hql.
--              DimCustomerScd2Job writes with Spark, which does not lay files out in Hive bucket order, so
--              hive.optimize.bucketmapjoin.sortedmerge must stay off for queries on this table.
--   Changes  : scd_hash covers the contact, demographic, address, tier, consent and home store columns, a CRM
--              change touching only fields outside the hash does not create a version. Deletes (cdc_op D) are
--              soft: the history stays and the current version carries is_deleted = true.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_customer (
    customer_sk                 BIGINT          COMMENT 'Surrogate key of the customer version',
    customer_ref                STRING          COMMENT 'CRM customer reference, CRM + 8 digits, business key',
    loyalty_id                  STRING          COMMENT 'SynthRewards member id, L + 9 digits, null for contacts without loyalty account',
    first_name                  STRING          COMMENT 'Given name (PII, restricted)',
    last_name                   STRING          COMMENT 'Family name (PII, restricted)',
    email_hash                  STRING          COMMENT 'Salted SHA-256 of the e-mail address',
    email_domain                STRING          COMMENT 'Domain part of the e-mail address',
    phone_hash                  STRING          COMMENT 'Salted SHA-256 of the normalised phone number',
    birth_year                  INT             COMMENT 'Year of birth, null when unknown',
    age_band                    STRING          COMMENT 'Age band at load time: 18-24, 25-34, 35-44, 45-54, 55-64, 65+ or UNKNOWN (sa_age_band)',
    gender_cd                   STRING          COMMENT 'Self declared gender: F, M, X or U',
    address                     STRUCT<line1:STRING,city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Home address of the customer version',
    enrollment_date             DATE            COMMENT 'SynthRewards enrollment date',
    loyalty_tier                STRING          COMMENT 'Loyalty tier of the version: BASIC, SILVER, GOLD or PLATINUM',
    marketing_opt_in            BOOLEAN         COMMENT 'Marketing consent of the version',
    preferred_store_id          STRING          COMMENT 'Home store chosen by the member',
    contact_channels            ARRAY<STRING>   COMMENT 'Channels the customer can be contacted on (EMAIL, SMS, MAIL) given contact data and consent',
    scd_hash                    STRING          COMMENT 'Hash of the tracked attributes of the version',
    effective_start_ts          TIMESTAMP       COMMENT 'Start of validity of the version (CRM cdc_ts of the change)',
    effective_end_ts            TIMESTAMP       COMMENT 'End of validity of the version, 9999-12-31 23:59:59 for the current one',
    is_current                  BOOLEAN         COMMENT 'True for the current version of the customer',
    is_deleted                  BOOLEAN         COMMENT 'True when the customer was deleted in CRM (cdc_op D), version kept for history',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Customer dimension (SCD2) from CRM changes, masked contact data, one row per customer version'
CLUSTERED BY (loyalty_id) SORTED BY (loyalty_id) INTO 64 BUCKETS
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_customer'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='2'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_supplier
--   Grain    : one row per supplier_id (SCD1), full refresh from erp dbo.supplier_master
--   Readers  : analytics/inventory_health.py, analytics/replenishment_analysis.py, sql/marts/mart_margin_summary.hql
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_supplier (
    supplier_sk                 BIGINT          COMMENT 'Surrogate key of the supplier, stable for a supplier_id',
    supplier_id                 STRING          COMMENT 'Supplier id, SUP + 5 digits, business key',
    supplier_name               STRING          COMMENT 'Supplier legal name',
    country_cd                  STRING          COMMENT 'ISO alpha-2 country of the supplier',
    lead_time_days              INT             COMMENT 'Contractual lead time from order to DC receipt in days',
    min_order_qty               INT             COMMENT 'Minimum order quantity in selling units',
    payment_terms               STRING          COMMENT 'Payment terms code from the ERP, for example NET30',
    rating                      DECIMAL(3,2)    COMMENT 'Supplier scorecard rating from 0.00 to 5.00',
    rating_band                 STRING          COMMENT 'Band derived from rating (business_rules.rating_band)',
    active_flag                 BOOLEAN         COMMENT 'True for suppliers that can receive purchase orders',
    extract_ts                  TIMESTAMP       COMMENT 'Time the JDBC extract read the ERP table',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Supplier dimension (SCD1) from the ERP supplier master, one row per supplier'
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_supplier'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='1'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- dim_promotion
--   Grain    : one row per promo_id (SCD1, latest planner version)
--   Readers  : fact_sales_builder.py (promo_sk), v_sales_enriched, price_promo_bridge.py,
--              analytics/promo_effectiveness.py, sql/marts/mart_promo_effectiveness.hql
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_core.dim_promotion (
    promo_sk                    BIGINT          COMMENT 'Surrogate key of the promotion',
    promo_id                    STRING          COMMENT 'Promotion id, PRM + 6 digits, business key',
    promo_name                  STRING          COMMENT 'Marketing name of the promotion',
    promo_type                  STRING          COMMENT 'Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER',
    discount_value              DECIMAL(18,4)   COMMENT 'Mechanic parameter: percent, amount or loyalty multiplier depending on promo_type',
    start_date                  DATE            COMMENT 'First day of the promotion',
    end_date                    DATE            COMMENT 'Last day of the promotion (inclusive)',
    duration_days               INT             COMMENT 'Length of the promotion in days, end_date - start_date + 1',
    channels                    ARRAY<STRING>   COMMENT 'Channels the promotion runs in: STORE, WEB, APP',
    eligible_sku_count          INT             COMMENT 'Number of SKUs covered by the promotion',
    eligible_store_count        INT             COMMENT 'Number of stores covered, all active stores for chain-wide promotions',
    is_chain_wide               BOOLEAN         COMMENT 'True when the promotion runs in every store',
    funding_supplier_id         STRING          COMMENT 'Supplier co-funding the promotion, null when funded by SynthMart',
    budget_amt                  DECIMAL(18,2)   COMMENT 'Planned markdown budget in USD',
    terms                       MAP<STRING,STRING> COMMENT 'Additional terms, keys depend on promo_type',
    load_ts                     TIMESTAMP       COMMENT 'Time the row was written'
)
COMMENT 'Promotion dimension (SCD1) from the promotion calendar, one row per promotion'
STORED AS PARQUET
LOCATION '/data/synthmart/warehouse/core/dim_promotion'
TBLPROPERTIES (
    'parquet.compression'='SNAPPY',
    'synthmart.scd.type'='1'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_core.dim_customer SET TBLPROPERTIES (
    'synthmart.pii'='true',
    'synthmart.pii.columns'='first_name,last_name,address',
    'synthmart.pii.hashed_columns'='email_hash,phone_hash'
);
ALTER TABLE synth_core.dim_store SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_core.dim_product SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_core.dim_supplier SET TBLPROPERTIES ('synthmart.pii'='false');

-- RDE-2341: comment only, is_comparable is now recomputed per fiscal period, keeps older environments in line
ALTER TABLE synth_core.dim_store CHANGE COLUMN is_comparable is_comparable BOOLEAN
    COMMENT 'True when the store has been open for at least 13 full fiscal periods';
