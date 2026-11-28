-- =====================================================================================================================
-- sql/ddl/raw/010_raw_pos_ecom.hql
--
-- Raw sales feeds: StoreLine POS transaction headers and lines, webstore / app orders.
--
--   table                 feed (FEED_CODE)                  landing file pattern                         format
--   --------------------  --------------------------------  -------------------------------------------  ---------------
--   pos_transactions_raw  pos_transactions (POS_TXN)        POS_TXN_S<store>_<yyyymmdd>.csv[.gz]          '|' + header
--   pos_line_items_raw    pos_line_items   (POS_LINE)       POS_LINE_S<store>_<yyyymmdd>.csv[.gz]         '|' + header
--   ecom_orders_raw       ecom_orders      (ECOM_ORDERS)    ECOM_ORDERS_<yyyymmdd>[_<hh>].json[.gz]      JSON lines
--
-- All business columns are STRING exactly as delivered. Typing, trimming and de-duplication happen in staging
-- (engineering/staging/stage_pos_transactions.py, stage_pos_line_items.py, stage_ecom_orders.py).
-- Partitions are registered by the ingestion jobs after the files are moved from landing to
-- /data/synthmart/raw/<feed>/ingest_dt=YYYY-MM-DD/ (ingestion/pos_ingest.py, ingestion/ecom_orders_ingest.py).
-- Column order must match the landing file layout, the feeds are positional.
--
-- Fresh environment: run the whole file. The statements in the "one-time upgrades" block at the end were applied
-- to qa and prod when their tickets shipped. On an existing environment they fail with "duplicate column" after
-- all CREATE statements have completed, which is expected.
--
-- Change history
--   2019-03-11  AKT  RDE-112   pos_transactions_raw and pos_line_items_raw for the StoreLine v7 extract
--   2019-04-02  AKT  RDE-131   skip.header.line.count, StoreLine started sending a header row
--   2019-09-16  SPN  RDE-305   ecom_orders_raw on the hcatalog JsonSerDe
--   2020-03-30  MRV  RDE-598   gzip landing files, nothing to change in the DDL (TEXTFILE reads .gz)
--   2021-01-25  DZE  RDE-1015  CDH 6.3: hcatalog core jar is on the HiveServer2 aux path, jar handling removed here
--   2021-05-10  SPN  RDE-1186  ecom_orders_raw.device_info map (webstore release 21.4)
--   2021-11-22  AKT  RDE-1470  pos_transactions_raw.record_hash (StoreLine v8 extract)
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
-- =====================================================================================================================

USE synth_raw;

-- ---------------------------------------------------------------------------------------------------------------------
-- pos_transactions_raw
--   Grain    : one line per POS receipt (header record) as exported by StoreLine at store close
--   Volume   : ~1,200 files and ~4.5M records per business day, about 2.1 GB uncompressed
--   Notes    : txn_id is only unique per store and business date. StoreLine re-sends a store file after a register
--              sync failure, so the same txn_id can arrive twice on consecutive ingest dates (record_hash tells
--              resends from corrections). Amounts are in store currency (CAD for the R04 Canadian stores).
--   Readers  : engineering/staging/stage_pos_transactions.py, sql/staging/stg_pos_transactions_load.hql (DR path),
--              monitoring/row_count_reconciler.py
--   Sample   : TS01012024011500012|S0101|R03|2024-01-15 10:42:17|2024-01-15|E004211|L000123456|SALE|CREDIT|3|
--              23.47|2.00|1.39|22.86|USD|POS_STORELINE|4f6a0c1e9b2d7e35a8c1f0b9d2e6a417   (one line in the file)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.pos_transactions_raw (
    txn_id                  STRING      COMMENT 'POS transaction id: T + store_id + yyyymmdd + 5-digit register sequence',
    store_id                STRING      COMMENT 'Selling store, S + 4 digits as configured in StoreLine',
    register_id             STRING      COMMENT 'Register (lane) that rang the receipt, R + 2 digits',
    txn_ts                  STRING      COMMENT 'Receipt close time in store local time, yyyy-MM-dd HH:mm:ss without zone offset',
    business_date           STRING      COMMENT 'StoreLine business date yyyy-MM-dd, differs from the txn_ts date after midnight',
    cashier_id              STRING      COMMENT 'Employee number of the cashier, E + 6 digits',
    loyalty_id              STRING      COMMENT 'SynthRewards member scanned at the register, L + 9 digits, empty for anonymous sales',
    txn_type                STRING      COMMENT 'Receipt type: SALE, RETURN, VOID or NO_SALE',
    tender_type             STRING      COMMENT 'Main tender: CASH, CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET or STORE_CREDIT (largest tender of a split)',
    item_count              STRING      COMMENT 'Number of items printed on the receipt, integer text',
    subtotal_amt            STRING      COMMENT 'Sum of line extended prices before transaction discounts, decimal text with 2 places',
    discount_amt            STRING      COMMENT 'Transaction level discount (coupons, employee discount), positive decimal text',
    tax_amt                 STRING      COMMENT 'Sales tax charged on the receipt, decimal text',
    total_amt               STRING      COMMENT 'Amount due after discount and tax: subtotal_amt - discount_amt + tax_amt',
    currency_cd             STRING      COMMENT 'ISO currency of every amount on the record: USD, or CAD for Canadian stores',
    source_system           STRING      COMMENT 'Originating system, always POS_STORELINE for this feed'
)
COMMENT 'StoreLine POS receipt headers as delivered, one record per receipt, all columns text'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the file (YYYY-MM-DD) registered by the ingestion job, not the business date'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '|'
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/pos_transactions'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='pos_transactions',
    'synthmart.feed_code'='POS_TXN'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- pos_line_items_raw
--   Grain    : one line per receipt line, delivered in a separate file per store and business date
--   Volume   : ~18M lines per business day
--   Notes    : lines of a receipt can arrive one ingest date after the header when a register syncs late.
--              PosLineItemsIngestJob always runs after PosTransactionsIngestJob and reports orphan lines.
--   Readers  : engineering/staging/stage_pos_line_items.py, sql/staging/stg_pos_line_items_load.hql (DR path),
--              monitoring/row_count_reconciler.py
--   Sample   : TS01012024011500012|1|S0101|2024-01-15|SKU0000101|012345678905|2|4.99|9.98|0.00||FOOD|N
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.pos_line_items_raw (
    txn_id                  STRING      COMMENT 'POS transaction id, joins to the receipt header on txn_id',
    line_nbr                STRING      COMMENT 'Line sequence on the receipt starting at 1, integer text',
    store_id                STRING      COMMENT 'Selling store, repeated from the receipt header',
    business_date           STRING      COMMENT 'StoreLine business date yyyy-MM-dd, repeated from the receipt header',
    sku_id                  STRING      COMMENT 'Item SKU, SKU + 7 digits, empty when the item was keyed by UPC only',
    upc                     STRING      COMMENT 'UPC as scanned, 12 digits, older registers strip leading zeros',
    qty                     STRING      COMMENT 'Units on the line, negative on return lines, integer text',
    unit_price              STRING      COMMENT 'Shelf price per unit at time of sale, decimal text',
    ext_price               STRING      COMMENT 'Extended price qty x unit_price as computed by the register',
    line_discount_amt       STRING      COMMENT 'Discount applied to this line at the register (promotion or manual markdown), positive',
    promo_id                STRING      COMMENT 'Promotion applied to the line, PRM + 6 digits, empty when none',
    tax_code                STRING      COMMENT 'Tax class of the item: STD, FOOD, EXEMPT or RX',
    return_flag             STRING      COMMENT 'Y for a return line, N otherwise'
)
COMMENT 'StoreLine POS receipt lines as delivered, one record per receipt line, all columns text'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the file (YYYY-MM-DD) registered by the ingestion job, not the business date'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '|'
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/pos_line_items'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='pos_line_items',
    'synthmart.feed_code'='POS_LINE'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- ecom_orders_raw
--   Grain    : one JSON document per order and status snapshot (an order is re-sent when its status changes)
--   Volume   : ~180k orders per day, peaks above 1M on Black Friday
--   Notes    : the hcatalog SerDe fails the whole query on a malformed line, so EcomOrdersIngestJob moves corrupt
--              records to the reject directory before files reach this location. Amounts arrive as JSON numbers
--              and are cast to DECIMAL(18,2) in staging (stage_ecom_orders.py casts the item structs).
--   Readers  : engineering/staging/stage_ecom_orders.py
--   Sample   : hdfs_download/landing/ecom_orders/20240115/ (one order per line, nested items and ship_to)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.ecom_orders_raw (
    order_id                STRING      COMMENT 'Webstore order number, W + 10 digits',
    order_ts                STRING      COMMENT 'Order placement time in UTC, ISO-8601 text as sent by the webstore or the app',
    customer_ref            STRING      COMMENT 'CRM customer reference, CRM + 8 digits, null for guest checkout',
    loyalty_id              STRING      COMMENT 'SynthRewards member attached at checkout, null for non members',
    channel                 STRING      COMMENT 'Ordering channel: WEB or APP',
    ship_to                 STRUCT<city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Delivery address, region_cd in SynthMart region codes, country_cd ISO alpha-2',
    items                   ARRAY<STRUCT<sku_id:STRING,qty:INT,unit_price:DOUBLE,discount_amt:DOUBLE,promo_id:STRING>> COMMENT 'Ordered items in cart order with quantity, unit price, item discount and promotion',
    payment                 STRUCT<method:STRING,amount:DOUBLE,currency_cd:STRING> COMMENT 'Captured payment: method, amount and ISO currency',
    order_status            STRING      COMMENT 'Order lifecycle status reported by the webstore at extract time',
    fulfillment_store_id    STRING      COMMENT 'Store or DC fulfilling the order, S0900 is the online fulfilment DC'
)
COMMENT 'Webstore and app orders as delivered (JSON lines), nested items, address and payment'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the file (YYYY-MM-DD), hourly files of one day share the partition'
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/ecom_orders'
TBLPROPERTIES (
    'synthmart.feed'='ecom_orders',
    'synthmart.feed_code'='ECOM_ORDERS'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.ecom_orders_raw SET TBLPROPERTIES ('synthmart.pii'='true', 'synthmart.pii.columns'='ship_to');
ALTER TABLE synth_raw.pos_transactions_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.pos_line_items_raw SET TBLPROPERTIES ('synthmart.pii'='false');

-- =====================================================================================================================
-- one-time upgrades (already applied in qa and prod, see header)
-- =====================================================================================================================

-- RDE-1186: device_info arrives with webstore release 21.4, older files read it as NULL
ALTER TABLE synth_raw.ecom_orders_raw ADD COLUMNS (
    device_info             MAP<STRING,STRING> COMMENT 'Client attributes sent by the app or browser (device_type, app_version, os), keys vary by release'
) CASCADE;

-- RDE-1470: StoreLine v8 appends record_hash as the last field, older files read it as NULL
ALTER TABLE synth_raw.pos_transactions_raw ADD COLUMNS (
    record_hash             STRING      COMMENT 'MD5 of the business fields computed by StoreLine, used to tell resends from corrections'
) CASCADE;
