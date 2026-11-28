-- =====================================================================================================================
-- sql/ddl/raw/030_raw_merchandising.hql
--
-- Raw merchandising feeds: product catalog, price changes, promotion calendar.
--
--   table                 feed (FEED_CODE)                     landing file pattern              format
--   --------------------  -----------------------------------  --------------------------------  -------------------------
--   product_catalog_raw   product_catalog (PRODUCT_CATALOG)    PRODUCT_CATALOG_<yyyymmdd>.csv    quoted CSV (OpenCSV) + header
--   price_history_raw     price_history (PRICE_CHANGES)        PRICE_CHANGES_<yyyymmdd>.csv      ',' delimited + header
--   promotions_raw        promotions (PROMOTIONS)              PROMOTIONS_<yyyymmdd>.json        JSON lines
--
-- The product catalog is a full daily snapshot (~250k active SKUs plus items discontinued in the last year).
-- Price changes and promotions are deltas, every file only carries records created or changed that day.
-- stg_price_history is loaded from price_history_raw by sql/staging/stg_price_history_load.hql.
--
-- Change history
--   2019-05-06  MRV  RDE-147   product_catalog_raw on LazySimpleSerDe (comma delimited)
--   2019-05-20  MRV  RDE-152   price_history_raw
--   2019-12-02  SPN  RDE-412   promotions_raw from the promotion planning tool (JSON lines)
--   2020-04-27  MRV  RDE-640   product_catalog_raw moved to OpenCSVSerde, product names and attributes contain commas
--   2021-04-12  MRV  RDE-1209  merchandising export is windows-1252, encoding set on price_history_raw
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
-- =====================================================================================================================

USE synth_raw;

-- ---------------------------------------------------------------------------------------------------------------------
-- product_catalog_raw
--   Grain    : one line per SKU, full snapshot per ingest date
--   Notes    : OpenCSVSerde hands every column to Hive as STRING whatever the declared type, so all columns stay
--              STRING here and are cast in StageProductJob (attributes_json is parsed into a map there).
--              Quotes inside fields are escaped with a backslash by the export.
--   Readers  : engineering/staging/stage_product.py
--   Sample   : hdfs_download/landing/product_catalog/20240115/ (every field quoted, attributes_json is a quoted
--              JSON object)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.product_catalog_raw (
    sku_id                  STRING      COMMENT 'Item SKU, SKU + 7 digits, business key of the product',
    upc                     STRING      COMMENT 'Primary UPC of the item, 12 digits with leading zeros',
    product_name            STRING      COMMENT 'Item description from the merchandising system, may contain commas and quotes',
    brand                   STRING      COMMENT 'Brand name, SynthMart Select for private label items',
    dept_cd                 STRING      COMMENT 'Department code D10 to D80',
    dept_name               STRING      COMMENT 'Department name: GROCERY, HOME, APPAREL, ELECTRONICS, BEAUTY, TOYS, OUTDOOR or PHARMACY',
    category_cd             STRING      COMMENT 'Category code C + 4 digits, the first two digits repeat the department number',
    category_name           STRING      COMMENT 'Category name, for example Fresh Produce, Dairy or Kitchen',
    subcategory_cd          STRING      COMMENT 'Subcategory code S + category digits + 2 digits, for example S101001',
    subcategory_name        STRING      COMMENT 'Subcategory name',
    supplier_id             STRING      COMMENT 'Primary supplier of the item, SUP + 5 digits',
    unit_cost               STRING      COMMENT 'Current landed unit cost in USD, decimal text with up to 4 places',
    list_price              STRING      COMMENT 'Regular chain-wide shelf price in USD, decimal text',
    uom                     STRING      COMMENT 'Selling unit of measure: EA, KG, LB or PK',
    pack_size               STRING      COMMENT 'Units per selling pack, integer text',
    launch_date             STRING      COMMENT 'First date the item may be sold, yyyy-MM-dd',
    discontinue_date        STRING      COMMENT 'Last selling date yyyy-MM-dd, empty for active items',
    private_label_flag      STRING      COMMENT 'Y for SynthMart own brand items, N otherwise',
    attributes_json         STRING      COMMENT 'Item attributes (size, colour, flavour, organic) as a JSON object text'
)
COMMENT 'Daily full product catalog snapshot from the merchandising system as delivered (quoted CSV), all columns text'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the snapshot (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    'separatorChar'=',',
    'quoteChar'='"',
    'escapeChar'='\\'
)
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/product_catalog'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='product_catalog',
    'synthmart.feed_code'='PRODUCT_CATALOG'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- price_history_raw
--   Grain    : one line per approved price change for a SKU at one store or chain-wide (store_id ALL)
--   Volume   : ~400k changes on a normal day, several million in the January clearance weeks
--   Notes    : a change can overlap an earlier open-ended price, staging closes the earlier range. Chain-wide
--              rows are expanded to stores only in the price/promo bridge (core).
--   Readers  : sql/staging/stg_price_history_load.hql (run by StagePriceHistoryJob)
--   Sample   : SKU0000101,ALL,REGULAR,4.99,2024-01-14,,cost change,2024-01-12 16:05:00
--              SKU0000205,S0103,MARKDOWN,12.49,2024-01-15,2024-01-21,competitive,2024-01-13 09:30:00
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.price_history_raw (
    sku_id                  STRING      COMMENT 'Item SKU, SKU + 7 digits',
    store_id                STRING      COMMENT 'Store the price applies to (S + 4 digits) or ALL for a chain-wide price',
    price_type              STRING      COMMENT 'Price type: REGULAR, MARKDOWN or CLEARANCE',
    price                   STRING      COMMENT 'Shelf price in store currency, decimal text',
    effective_start_date    STRING      COMMENT 'First day the price is active, yyyy-MM-dd',
    effective_end_date      STRING      COMMENT 'Last day the price is active, yyyy-MM-dd, empty for an open ended price',
    change_reason           STRING      COMMENT 'Reason entered by the pricing analyst (cost change, competitive, seasonal, clearance)',
    change_ts               STRING      COMMENT 'Approval time of the change in the pricing system, yyyy-MM-dd HH:mm:ss'
)
COMMENT 'Approved price changes from the pricing system as delivered (comma delimited), store level or chain-wide'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the change file (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/price_history'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='price_history',
    'synthmart.feed_code'='PRICE_CHANGES'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- promotions_raw
--   Grain    : one JSON document per promotion version, re-sent in full whenever the planners change it
--   Volume   : a few hundred documents per day, ~1,500 promotions active at a time
--   Notes    : eligible_skus can hold more than 20k SKUs for a department-wide event, which makes single JSON
--              lines of several MB. Supplier funding feeds the promo ROI and the finance margin mart.
--   Readers  : engineering/staging/stage_promotions.py
--   Sample   : hdfs_download/landing/promotions/20240115/ (one promotion version per line)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.promotions_raw (
    promo_id                STRING      COMMENT 'Promotion id, PRM + 6 digits',
    promo_name              STRING      COMMENT 'Marketing name of the promotion',
    promo_type              STRING      COMMENT 'Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER',
    discount_value          DOUBLE      COMMENT 'Mechanic parameter: percent for PCT_OFF, amount for AMT_OFF and BUNDLE, multiplier for LOYALTY_MULTIPLIER',
    start_date              STRING      COMMENT 'First day of the promotion, yyyy-MM-dd',
    end_date                STRING      COMMENT 'Last day of the promotion (inclusive), yyyy-MM-dd',
    channels                ARRAY<STRING> COMMENT 'Channels the promotion runs in: STORE, WEB, APP',
    eligible_skus           ARRAY<STRING> COMMENT 'SKUs covered by the promotion as exported by the planning tool',
    eligible_stores         ARRAY<STRING> COMMENT 'Stores covered by the promotion, empty for a chain-wide promotion',
    funding_supplier_id     STRING      COMMENT 'Supplier co-funding the promotion, SUP + 5 digits, null when funded by SynthMart',
    budget_amt              DOUBLE      COMMENT 'Planned markdown budget of the promotion in USD',
    terms                   MAP<STRING,STRING> COMMENT 'Additional terms (min_qty, max_per_customer, coupon_code), keys depend on promo_type'
)
COMMENT 'Promotion calendar from the promotion planning tool as delivered (JSON lines), one document per version'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the promotion file (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/promotions'
TBLPROPERTIES (
    'synthmart.feed'='promotions',
    'synthmart.feed_code'='PROMOTIONS'
);

-- RDE-1209: change_reason is typed in the pricing UI with accented characters, the export is windows-1252
ALTER TABLE synth_raw.price_history_raw SET SERDEPROPERTIES ('serialization.encoding'='windows-1252');

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.product_catalog_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.price_history_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.promotions_raw SET TBLPROPERTIES ('synthmart.pii'='false');
