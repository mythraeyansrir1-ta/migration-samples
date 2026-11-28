-- =====================================================================================================================
-- sql/ddl/stage/100_stage_sales_digital.hql
--
-- Staging tables of the sales and digital feeds. Managed Parquet (snappy) in synth_stage, one partition per
-- business date, written with dynamic partition overwrite so that late arriving records rewrite their own date.
--
--   table                    partition     primary writer (engineering/staging)          Hive writer (DR / legacy)
--   -----------------------  ------------  -------------------------------------------   ---------------------------------------
--   stg_pos_transactions     business_dt   StagePosTransactionsJob                       sql/staging/stg_pos_transactions_load.hql
--   stg_pos_line_items       business_dt   StagePosLineItemsJob                          sql/staging/stg_pos_line_items_load.hql
--   stg_ecom_orders          order_dt      StageEcomOrdersJob                            -
--   stg_clickstream_events   event_dt      StageClickstreamJob                           -
--   stg_returns              return_dt     StageReturnsJob                               sql/staging/stg_returns_load.hql
--
-- Amounts are DECIMAL(18,2) in transaction currency, conversion to USD happens in the core facts.
-- The Spark writers must keep spark.sql.parquet.writeLegacyFormat=true: Hive 2.1 cannot read the compact
-- INT64 decimal encoding, and the DR loads plus sql/maintenance/compact_small_files.hql go through Hive.
-- Partition retention is 120 days (retention.stage_days), purged by sql/maintenance/drop_expired_partitions.hql.
--
-- Change history
--   2019-05-13  MRV  RDE-140   stage layer: stg_pos_transactions and stg_pos_line_items loaded by Hive
--   2019-10-07  SPN  RDE-318   stg_ecom_orders
--   2019-11-18  SPN  RDE-381   stg_clickstream_events
--   2020-01-27  RBW  RDE-455   stg_returns
--   2020-08-17  MRV  RDE-812   POS staging moved to Spark, the HQL loads stay as the DR path
--   2021-10-04  MRV  RDE-1432  amounts DOUBLE to DECIMAL(18,2), partitions rebuilt by a one-off Spark backfill
--   2021-11-29  SPN  RDE-1490  stg_clickstream_events rebuilt for collector SDK 5 (properties, is_bot)
--   2022-02-14  KMB  RDE-1601  auto.purge on the stage tables, INSERT OVERWRITE was filling the HDFS trash
--   2022-09-19  SPN  RDE-1874  clickstream v2 cutover finished, the pre-v2 clickstream stage copy is retired
--   2023-05-08  MRV  RDE-2177  dup_count comment clarified (copies received, not copies removed)
-- =====================================================================================================================

USE synth_stage;

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_pos_transactions
--   Grain    : one row per txn_id and business date, latest copy of re-sent receipts kept
--   Readers  : engineering/core/fact_sales_builder.py, engineering/late_arriving_handler.py,
--              monitoring/row_count_reconciler.py
--   Notes    : rejected records (unparseable timestamps, amount mismatch above 0.01) go to
--              /data/synthmart/reject/pos_transactions/<yyyymmdd>/ and never reach this table.
--   Derived  : business_dt   from business_date, falls back to the txn_ts date when StoreLine sends none
--              dup_count     count of raw copies per (txn_id, business_dt) in the load window
--              ingest_dt     raw partition of the copy that won (latest ingest_dt, then latest txn_ts)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_pos_transactions (
    txn_id                  STRING          COMMENT 'POS transaction id: T + store_id + yyyymmdd + 5-digit register sequence',
    store_id                STRING          COMMENT 'Selling store id, S + 4 digits',
    register_id             STRING          COMMENT 'Register (lane) id, R + 2 digits',
    txn_ts                  TIMESTAMP       COMMENT 'Receipt close time in store local time',
    cashier_id              STRING          COMMENT 'Cashier employee number, E + 6 digits',
    loyalty_id              STRING          COMMENT 'SynthRewards member id, null for anonymous sales (blank values are nulled)',
    txn_type                STRING          COMMENT 'Receipt type: SALE, RETURN, VOID or NO_SALE',
    tender_type             STRING          COMMENT 'Main tender: CASH, CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET or STORE_CREDIT',
    item_count              INT             COMMENT 'Number of items printed on the receipt',
    subtotal_amt            DECIMAL(18,2)   COMMENT 'Sum of line extended prices before transaction discounts, transaction currency',
    discount_amt            DECIMAL(18,2)   COMMENT 'Transaction level discount, positive, transaction currency',
    tax_amt                 DECIMAL(18,2)   COMMENT 'Sales tax charged on the receipt, transaction currency',
    total_amt               DECIMAL(18,2)   COMMENT 'Amount due: subtotal_amt - discount_amt + tax_amt, transaction currency',
    currency_cd             STRING          COMMENT 'ISO currency of the amounts, USD or CAD',
    source_system           STRING          COMMENT 'Originating system, POS_STORELINE',
    record_hash             STRING          COMMENT 'Hash of the business columns, used for change detection of re-sent receipts',
    dup_count               INT             COMMENT 'Number of copies of this txn_id received for the business date, 1 when unique, latest copy kept',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) the kept copy was read from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed and de-duplicated StoreLine POS receipt headers, one row per txn_id and business date'
PARTITIONED BY (
    business_dt             STRING          COMMENT 'StoreLine business date of the receipt (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_pos_line_items
--   Grain    : one row per txn_id, line_nbr and business date
--   Readers  : engineering/core/fact_sales_builder.py
--   Notes    : orphan lines (no header in the load window) are kept, the fact build parks them until the
--              header arrives, at most late_arrival_window_days (7) later.
--   Derived  : upc           left padded to 12 digits (normalize_upc)
--              return_flag   Y/N text to boolean
--              ext_price     checked against qty x unit_price with a 0.01 tolerance (validate_line_math)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_pos_line_items (
    txn_id                  STRING          COMMENT 'POS transaction id, joins to stg_pos_transactions on txn_id and business_dt',
    line_nbr                INT             COMMENT 'Line sequence on the receipt starting at 1',
    store_id                STRING          COMMENT 'Selling store id, S + 4 digits',
    sku_id                  STRING          COMMENT 'Item SKU, SKU + 7 digits',
    upc                     STRING          COMMENT 'UPC normalised to 12 digits, left padded with zeros',
    qty                     INT             COMMENT 'Units on the line, negative on return lines',
    unit_price              DECIMAL(18,2)   COMMENT 'Shelf price per unit at time of sale, transaction currency',
    ext_price               DECIMAL(18,2)   COMMENT 'Extended price qty x unit_price, transaction currency',
    line_discount_amt       DECIMAL(18,2)   COMMENT 'Discount applied to the line at the register, positive, transaction currency',
    promo_id                STRING          COMMENT 'Promotion applied at the register, PRM + 6 digits, null when none',
    tax_code                STRING          COMMENT 'Tax class of the item: STD, FOOD, EXEMPT or RX',
    return_flag             BOOLEAN         COMMENT 'True for return lines (Y in the raw feed)',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) the line was read from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed StoreLine POS receipt lines, one row per receipt line and business date'
PARTITIONED BY (
    business_dt             STRING          COMMENT 'StoreLine business date of the receipt (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_ecom_orders
--   Grain    : one row per order_id, latest status snapshot within the load window
--   Readers  : engineering/core/fact_sales_builder.py (items exploded with posexplode),
--              engineering/core/web_sessionization.py, analytics/attribution_model.py
--   Notes    : the items structs keep the nested layout of the feed, amounts cast to DECIMAL(18,2) in place.
--   Derived  : payment_method, payment_amt, currency_cd   flattened from the raw payment struct
--              device_type, app_version                    looked up in the raw device_info map
--              order_dt                                    UTC date of order_ts (placement time, stable across
--                                                          the status snapshots of an order)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_ecom_orders (
    order_id                STRING          COMMENT 'Webstore order number, W + 10 digits',
    order_ts                TIMESTAMP       COMMENT 'Order placement time (UTC)',
    customer_ref            STRING          COMMENT 'CRM customer reference, null for guest checkout',
    loyalty_id              STRING          COMMENT 'SynthRewards member id, null for non members',
    channel                 STRING          COMMENT 'Ordering channel: WEB or APP',
    ship_to                 STRUCT<city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Delivery address: city, SynthMart region, postal code, ISO country',
    items                   ARRAY<STRUCT<sku_id:STRING,qty:INT,unit_price:DECIMAL(18,2),discount_amt:DECIMAL(18,2),promo_id:STRING>> COMMENT 'Ordered items in cart order, amounts cast to DECIMAL(18,2)',
    item_count              INT             COMMENT 'Item count of the order derived from the items array',
    payment_method          STRING          COMMENT 'Payment method taken from the payment struct (CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET)',
    payment_amt             DECIMAL(18,2)   COMMENT 'Captured payment amount in order currency',
    currency_cd             STRING          COMMENT 'ISO currency of the order, USD or CAD',
    order_status            STRING          COMMENT 'Order status of the latest snapshot received for the order',
    fulfillment_store_id    STRING          COMMENT 'Fulfilling store or DC, S0900 for the online fulfilment DC',
    device_type             STRING          COMMENT 'Client device class from device_info: desktop, mobile, tablet or bot',
    app_version             STRING          COMMENT 'App version from device_info, null for browser orders',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) of the kept snapshot',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed webstore and app orders with nested items, latest status snapshot per order'
PARTITIONED BY (
    order_dt                STRING          COMMENT 'Order date (YYYY-MM-DD) of order_ts in UTC'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_clickstream_events
--   Grain    : one row per event_id (collector retries deliver duplicates, the first copy is kept)
--   Readers  : engineering/core/web_sessionization.py
--   Notes    : refreshed every hour by the clickstream workflow (wf_clickstream_hourly), which leaves many small
--              files per event_dt partition. sql/maintenance/compact_small_files.hql rewrites the previous day.
--   Derived  : page_type, referrer_domain, device_type, browser, is_bot   Hive/Spark UDFs sa_* (common/udfs.py)
--              geo_country_cd, geo_region_cd                           flattened from the raw geo struct
--              event_dt                                                UTC date of event_ts, so events of one
--                                                                      ingest hour can land in two partitions
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_clickstream_events (
    event_id                STRING          COMMENT 'Collector event id, 32 hex characters, unique after de-duplication',
    event_ts                TIMESTAMP       COMMENT 'Client event time (UTC)',
    anonymous_id            STRING          COMMENT 'First-party cookie or app install id, anon- + 12 hex characters',
    loyalty_id              STRING          COMMENT 'SynthRewards member id when the visitor is logged in, null otherwise',
    event_type              STRING          COMMENT 'page_view, product_view, search, add_to_cart, remove_from_cart, checkout_start, purchase or login',
    page_url                STRING          COMMENT 'Page URL as delivered by the collector',
    page_type               STRING          COMMENT 'Page class: HOME, CATEGORY, PRODUCT, SEARCH, CART, CHECKOUT, CONFIRMATION, ACCOUNT or OTHER (sa_page_type)',
    referrer_domain         STRING          COMMENT 'Host name of the referrer URL, null for direct traffic (sa_referrer_domain)',
    sku_id                  STRING          COMMENT 'Product of product_view and cart events, null otherwise',
    search_term             STRING          COMMENT 'Search text of search events, null otherwise',
    order_id                STRING          COMMENT 'Webstore order number of purchase events, null otherwise',
    device_type             STRING          COMMENT 'Device class from the user agent: desktop, mobile, tablet or bot (sa_device_type)',
    browser                 STRING          COMMENT 'Browser family from the user agent (sa_browser)',
    geo_country_cd          STRING          COMMENT 'ISO alpha-2 country of the collector geo lookup',
    geo_region_cd           STRING          COMMENT 'SynthMart region of the collector geo lookup',
    properties              MAP<STRING,STRING> COMMENT 'Free form event properties as delivered, empty map for events before SDK 5',
    is_bot                  BOOLEAN         COMMENT 'True for crawler and monitoring traffic (sa_is_bot), kept for traffic reporting',
    ingest_dt               STRING          COMMENT 'Raw partition date (YYYY-MM-DD) the event was read from',
    ingest_hour             STRING          COMMENT 'Raw partition hour (00 to 23) the event was read from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Enriched website and app clickstream events with page type, device, browser and bot flag'
PARTITIONED BY (
    event_dt                STRING          COMMENT 'Event date (YYYY-MM-DD) of event_ts in UTC'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_returns
--   Grain    : one row per return_id and SKU
--   Readers  : engineering/core/fact_returns_builder.py, legacy/hive_context_etl.py
--   Notes    : the legacy Hive load (stg_returns_load.hql) normalises reason codes through a streaming script,
--              the Spark job does the same mapping natively. Both must produce identical partitions.
--   Derived  : return_reason_cd   upper-cased and trimmed, unknown codes become OTHER (reason groups are derived
--                                 later in fact_returns)
--              restock_flag       Y/N text to boolean
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_returns (
    return_id               STRING          COMMENT 'Return id, RTN + 9 digits',
    original_txn_id         STRING          COMMENT 'POS transaction of the original sale, null for online orders and returns without receipt',
    original_order_id       STRING          COMMENT 'Webstore order of the original sale, null for store sales',
    store_id                STRING          COMMENT 'Store that accepted the return, S0900 for parcels returned to the online DC',
    sku_id                  STRING          COMMENT 'Returned item SKU',
    return_qty              INT             COMMENT 'Units returned, positive',
    refund_amt              DECIMAL(18,2)   COMMENT 'Refund paid to the customer in store currency',
    return_reason_cd        STRING          COMMENT 'Return reason code, codes outside the agreed list are mapped to OTHER',
    return_ts               TIMESTAMP       COMMENT 'Time the return was processed, store local time',
    channel                 STRING          COMMENT 'Channel of the original sale: STORE, WEB or APP',
    condition_cd            STRING          COMMENT 'Item condition at return: NEW, OPENED or DAMAGED',
    restock_flag            BOOLEAN         COMMENT 'True when the item goes back to sellable stock',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) the return was read from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed customer returns from stores and the online returns desk, one row per return and SKU'
PARTITIONED BY (
    return_dt               STRING          COMMENT 'Date (YYYY-MM-DD) of return_ts'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- RDE-1601: skip the HDFS trash when partitions are overwritten or dropped
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_stage.stg_pos_transactions SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_pos_line_items SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_ecom_orders SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_clickstream_events SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_returns SET TBLPROPERTIES ('auto.purge'='true');

-- RDE-2177: comment only, keeps environments created before the change in line with the CREATE above
ALTER TABLE synth_stage.stg_pos_transactions CHANGE COLUMN dup_count dup_count INT
    COMMENT 'Number of copies of this txn_id received for the business date, 1 when unique, latest copy kept' CASCADE;
