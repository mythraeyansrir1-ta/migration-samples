# `synth_raw` — data dictionary

Raw landing layer. External tables laid directly over the files delivered by upstream systems (SFTP pushes, Avro exports). All business columns are kept as delivered; partitions are registered by the ingestion jobs.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`pos_transactions_raw`](#synth_rawpos_transactions_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/pos_transactions` |
| [`pos_line_items_raw`](#synth_rawpos_line_items_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/pos_line_items` |
| [`ecom_orders_raw`](#synth_rawecom_orders_raw) | external | TEXTFILE / JsonSerDe | ingest_dt | — | `/data/synthmart/raw/ecom_orders` |
| [`customer_master_raw`](#synth_rawcustomer_master_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/customer_master` |
| [`loyalty_events_raw`](#synth_rawloyalty_events_raw) | external | AVRO | ingest_dt | — | `/data/synthmart/raw/loyalty_events` |
| [`clickstream_events_raw`](#synth_rawclickstream_events_raw) | external | TEXTFILE / JsonSerDe | ingest_dt, ingest_hour | — | `/data/synthmart/raw/clickstream` |
| [`product_catalog_raw`](#synth_rawproduct_catalog_raw) | external | TEXTFILE / OpenCSVSerde | ingest_dt | — | `/data/synthmart/raw/product_catalog` |
| [`price_history_raw`](#synth_rawprice_history_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/price_history` |
| [`promotions_raw`](#synth_rawpromotions_raw) | external | TEXTFILE / JsonSerDe | ingest_dt | — | `/data/synthmart/raw/promotions` |
| [`inventory_snapshot_raw`](#synth_rawinventory_snapshot_raw) | external | TEXTFILE / RegexSerDe | snapshot_dt | — | `/data/synthmart/raw/inventory_snapshot` |
| [`shipments_raw`](#synth_rawshipments_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/shipments` |
| [`returns_raw`](#synth_rawreturns_raw) | external | TEXTFILE | ingest_dt | — | `/data/synthmart/raw/returns` |

## `synth_raw.pos_transactions_raw`

StoreLine POS receipt headers as delivered, one record per receipt, all columns text

- **DDL:** `sql/ddl/raw/010_raw_pos_ecom.hql`
- **Written by:** `store_analytics.ingestion.pos_ingest:PosTransactionsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/maintenance/msck_repair_raw.hql`, `sql/staging/stg_pos_transactions_load.hql`, `store_analytics.engineering.staging.stage_pos_transactions:StagePosTransactionsJob`, `store_analytics.ingestion.pos_ingest:PosLineItemsIngestJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `txn_id` | `STRING` | POS transaction id: T + store_id + yyyymmdd + 5-digit register sequence |
| 2 | `store_id` | `STRING` | Selling store, S + 4 digits as configured in StoreLine |
| 3 | `register_id` | `STRING` | Register (lane) that rang the receipt, R + 2 digits |
| 4 | `txn_ts` | `STRING` | Receipt close time in store local time, yyyy-MM-dd HH:mm:ss without zone offset |
| 5 | `business_date` | `STRING` | StoreLine business date yyyy-MM-dd, differs from the txn_ts date after midnight |
| 6 | `cashier_id` | `STRING` | Employee number of the cashier, E + 6 digits |
| 7 | `loyalty_id` | `STRING` | SynthRewards member scanned at the register, L + 9 digits, empty for anonymous sales |
| 8 | `txn_type` | `STRING` | Receipt type: SALE, RETURN, VOID or NO_SALE |
| 9 | `tender_type` | `STRING` | Main tender: CASH, CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET or STORE_CREDIT (largest tender of a split) |
| 10 | `item_count` | `STRING` | Number of items printed on the receipt, integer text |
| 11 | `subtotal_amt` | `STRING` | Sum of line extended prices before transaction discounts, decimal text with 2 places |
| 12 | `discount_amt` | `STRING` | Transaction level discount (coupons, employee discount), positive decimal text |
| 13 | `tax_amt` | `STRING` | Sales tax charged on the receipt, decimal text |
| 14 | `total_amt` | `STRING` | Amount due after discount and tax: subtotal_amt - discount_amt + tax_amt |
| 15 | `currency_cd` | `STRING` | ISO currency of every amount on the record: USD, or CAD for Canadian stores |
| 16 | `source_system` | `STRING` | Originating system, always POS_STORELINE for this feed |
| 17 | `record_hash` | `STRING` | MD5 of the business fields computed by StoreLine, used to tell resends from corrections |
| P | `ingest_dt` | `STRING` | Landing date of the file (YYYY-MM-DD) registered by the ingestion job, not the business date (partition column) |

## `synth_raw.pos_line_items_raw`

StoreLine POS receipt lines as delivered, one record per receipt line, all columns text

- **DDL:** `sql/ddl/raw/010_raw_pos_ecom.hql`
- **Written by:** `store_analytics.ingestion.pos_ingest:PosLineItemsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/staging/stg_pos_line_items_load.hql`, `store_analytics.engineering.staging.stage_pos_line_items:StagePosLineItemsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `txn_id` | `STRING` | POS transaction id, joins to the receipt header on txn_id |
| 2 | `line_nbr` | `STRING` | Line sequence on the receipt starting at 1, integer text |
| 3 | `store_id` | `STRING` | Selling store, repeated from the receipt header |
| 4 | `business_date` | `STRING` | StoreLine business date yyyy-MM-dd, repeated from the receipt header |
| 5 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits, empty when the item was keyed by UPC only |
| 6 | `upc` | `STRING` | UPC as scanned, 12 digits, older registers strip leading zeros |
| 7 | `qty` | `STRING` | Units on the line, negative on return lines, integer text |
| 8 | `unit_price` | `STRING` | Shelf price per unit at time of sale, decimal text |
| 9 | `ext_price` | `STRING` | Extended price qty x unit_price as computed by the register |
| 10 | `line_discount_amt` | `STRING` | Discount applied to this line at the register (promotion or manual markdown), positive |
| 11 | `promo_id` | `STRING` | Promotion applied to the line, PRM + 6 digits, empty when none |
| 12 | `tax_code` | `STRING` | Tax class of the item: STD, FOOD, EXEMPT or RX |
| 13 | `return_flag` | `STRING` | Y for a return line, N otherwise |
| P | `ingest_dt` | `STRING` | Landing date of the file (YYYY-MM-DD) registered by the ingestion job, not the business date (partition column) |

## `synth_raw.ecom_orders_raw`

Webstore and app orders as delivered (JSON lines), nested items, address and payment

- **DDL:** `sql/ddl/raw/010_raw_pos_ecom.hql`
- **Written by:** `store_analytics.ingestion.ecom_orders_ingest:EcomOrdersIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `store_analytics.engineering.staging.stage_ecom_orders:StageEcomOrdersJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `order_id` | `STRING` | Webstore order number, W + 10 digits |
| 2 | `order_ts` | `STRING` | Order placement time in UTC, ISO-8601 text as sent by the webstore or the app |
| 3 | `customer_ref` | `STRING` | CRM customer reference, CRM + 8 digits, null for guest checkout |
| 4 | `loyalty_id` | `STRING` | SynthRewards member attached at checkout, null for non members |
| 5 | `channel` | `STRING` | Ordering channel: WEB or APP |
| 6 | `ship_to` | `STRUCT<CITY:STRING,REGION_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Delivery address, region_cd in SynthMart region codes, country_cd ISO alpha-2 |
| 7 | `items` | `ARRAY<STRUCT<SKU_ID:STRING,QTY:INT,UNIT_PRICE:DOUBLE,DISCOUNT_AMT:DOUBLE,PROMO_ID:STRING>>` | Ordered items in cart order with quantity, unit price, item discount and promotion |
| 8 | `payment` | `STRUCT<METHOD:STRING,AMOUNT:DOUBLE,CURRENCY_CD:STRING>` | Captured payment: method, amount and ISO currency |
| 9 | `order_status` | `STRING` | Order lifecycle status reported by the webstore at extract time |
| 10 | `fulfillment_store_id` | `STRING` | Store or DC fulfilling the order, S0900 is the online fulfilment DC |
| 11 | `device_info` | `MAP<STRING,STRING>` | Client attributes sent by the app or browser (device_type, app_version, os), keys vary by release |
| P | `ingest_dt` | `STRING` | Landing date of the file (YYYY-MM-DD), hourly files of one day share the partition (partition column) |

## `synth_raw.customer_master_raw`

CRM customer master change records (CDC) as delivered, clear-text PII, all columns text

- **DDL:** `sql/ddl/raw/020_raw_customer_digital.hql`
- **Written by:** `store_analytics.ingestion.customer_cdc_ingest:CustomerCdcIngestJob`, `store_analytics.ingestion.jdbc_extracts:CrmCustomerFullExtractJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `store_analytics.engineering.staging.stage_customer_cdc:StageCustomerCdcJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_ref` | `STRING` | CRM customer reference, CRM + 8 digits, business key of the customer |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id, L + 9 digits, empty for CRM contacts without a loyalty account |
| 3 | `first_name` | `STRING` | Given name as captured in CRM, free text (PII) |
| 4 | `last_name` | `STRING` | Family name as captured in CRM, free text (PII) |
| 5 | `email` | `STRING` | Contact e-mail address (PII), hashed and reduced to its domain in staging |
| 6 | `phone` | `STRING` | Contact phone number in any format (PII), normalised and hashed in staging |
| 7 | `birth_date` | `STRING` | Date of birth yyyy-MM-dd (PII), only the birth year is kept downstream |
| 8 | `gender_cd` | `STRING` | Self declared gender: F, M, X or U (unknown) |
| 9 | `address_line1` | `STRING` | Street address line of the home address (PII) |
| 10 | `city` | `STRING` | City of the home address |
| 11 | `region_cd` | `STRING` | SynthMart region of the home address (R01 to R04), empty outside the store footprint |
| 12 | `postal_cd` | `STRING` | Postal or ZIP code of the home address |
| 13 | `country_cd` | `STRING` | ISO alpha-2 country of the home address, US or CA |
| 14 | `enrollment_date` | `STRING` | SynthRewards enrollment date yyyy-MM-dd, empty for non members |
| 15 | `loyalty_tier` | `STRING` | Current loyalty tier: BASIC, SILVER, GOLD or PLATINUM |
| 16 | `marketing_opt_in` | `STRING` | Marketing consent as Y or N text, absent consent is treated as N |
| 17 | `preferred_store_id` | `STRING` | Home store chosen by the member, S + 4 digits |
| 18 | `cdc_op` | `STRING` | Change type from the CRM CDC export: I insert, U update, D delete |
| 19 | `cdc_ts` | `STRING` | Commit time of the change in CRM, yyyy-MM-dd HH:mm:ss.SSS in UTC |
| P | `ingest_dt` | `STRING` | Landing date of the CDC file (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.loyalty_events_raw`

SynthRewards loyalty events exported by the loyalty platform as Avro, one record per points movement

- **DDL:** `sql/ddl/raw/020_raw_customer_digital.hql`
- **Written by:** `store_analytics.ingestion.loyalty_events_ingest:LoyaltyEventsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `store_analytics.engineering.staging.stage_loyalty:StageLoyaltyEventsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `event_id` | `STRING` | Loyalty platform event id, 32 hex characters |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id, L + 9 digits |
| 3 | `event_type` | `STRING` | Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE |
| 4 | `points` | `BIGINT` | Signed points: positive for EARN, negative for REDEEM and EXPIRE, either sign for ADJUST, 0 for TIER_CHANGE |
| 5 | `event_ts` | `STRING` | Event time in UTC as ISO-8601 text |
| 6 | `txn_id` | `STRING` | POS transaction or webstore order that produced the event, null for expiries and manual adjustments |
| 7 | `store_id` | `STRING` | Store of the triggering transaction, null for online and batch events |
| 8 | `channel` | `STRING` | Channel of the triggering transaction: STORE, WEB or APP, null for batch events |
| 9 | `reason_cd` | `STRING` | Reason for ADJUST and EXPIRE events (goodwill, fraud reversal, inactivity), code list owned by the loyalty team |
| 10 | `tier_before` | `STRING` | Loyalty tier before a TIER_CHANGE event, null for other event types |
| 11 | `tier_after` | `STRING` | Loyalty tier after a TIER_CHANGE event, null for other event types |
| P | `ingest_dt` | `STRING` | Landing date of the export (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.clickstream_events_raw`

Website and app clickstream events as delivered by the collector (JSON lines), hourly files

- **DDL:** `sql/ddl/raw/020_raw_customer_digital.hql`
- **Written by:** `store_analytics.ingestion.clickstream_ingest:ClickstreamIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/maintenance/msck_repair_raw.hql`, `store_analytics.engineering.staging.stage_clickstream:StageClickstreamJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, maintenance, web_analytics

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `event_id` | `STRING` | Collector event id, 32 hex characters, unique per event |
| 2 | `event_ts` | `STRING` | Client event time in UTC, ISO-8601 text with milliseconds |
| 3 | `anonymous_id` | `STRING` | First-party cookie or app install id, anon- + 12 hex characters |
| 4 | `loyalty_id` | `STRING` | SynthRewards member id when the visitor is logged in, null otherwise |
| 5 | `event_type` | `STRING` | page_view, product_view, search, add_to_cart, remove_from_cart, checkout_start, purchase or login |
| 6 | `page_url` | `STRING` | Full page URL including the query string |
| 7 | `referrer_url` | `STRING` | HTTP referrer URL, null for direct traffic and app events |
| 8 | `sku_id` | `STRING` | Product of product_view and cart events, null otherwise |
| 9 | `search_term` | `STRING` | Search box text of search events, null otherwise |
| 10 | `order_id` | `STRING` | Webstore order number of purchase events, null otherwise |
| 11 | `user_agent` | `STRING` | Raw HTTP user agent, used for device, browser and bot classification in staging |
| 12 | `geo` | `STRUCT<COUNTRY_CD:STRING,REGION_CD:STRING,CITY:STRING>` | Geo lookup done by the collector (country, SynthMart region, city), client addresses are not delivered |
| 13 | `properties` | `MAP<STRING,STRING>` | Free form event properties (campaign, experiment, list position), keys vary by event type |
| P | `ingest_dt` | `STRING` | Landing date of the hourly file (YYYY-MM-DD, UTC) (partition column) |
| P | `ingest_hour` | `STRING` | Landing hour of the file, two digits 00 to 23 (UTC) (partition column) |

## `synth_raw.product_catalog_raw`

Daily full product catalog snapshot from the merchandising system as delivered (quoted CSV), all columns text

- **DDL:** `sql/ddl/raw/030_raw_merchandising.hql`
- **Written by:** `store_analytics.ingestion.product_catalog_ingest:ProductCatalogIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `store_analytics.engineering.staging.stage_product:StageProductJob`, `store_analytics.ingestion.product_catalog_ingest:ProductCatalogIngestJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, maintenance, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits, business key of the product |
| 2 | `upc` | `STRING` | Primary UPC of the item, 12 digits with leading zeros |
| 3 | `product_name` | `STRING` | Item description from the merchandising system, may contain commas and quotes |
| 4 | `brand` | `STRING` | Brand name, SynthMart Select for private label items |
| 5 | `dept_cd` | `STRING` | Department code D10 to D80 |
| 6 | `dept_name` | `STRING` | Department name: GROCERY, HOME, APPAREL, ELECTRONICS, BEAUTY, TOYS, OUTDOOR or PHARMACY |
| 7 | `category_cd` | `STRING` | Category code C + 4 digits, the first two digits repeat the department number |
| 8 | `category_name` | `STRING` | Category name, for example Fresh Produce, Dairy or Kitchen |
| 9 | `subcategory_cd` | `STRING` | Subcategory code S + category digits + 2 digits, for example S101001 |
| 10 | `subcategory_name` | `STRING` | Subcategory name |
| 11 | `supplier_id` | `STRING` | Primary supplier of the item, SUP + 5 digits |
| 12 | `unit_cost` | `STRING` | Current landed unit cost in USD, decimal text with up to 4 places |
| 13 | `list_price` | `STRING` | Regular chain-wide shelf price in USD, decimal text |
| 14 | `uom` | `STRING` | Selling unit of measure: EA, KG, LB or PK |
| 15 | `pack_size` | `STRING` | Units per selling pack, integer text |
| 16 | `launch_date` | `STRING` | First date the item may be sold, yyyy-MM-dd |
| 17 | `discontinue_date` | `STRING` | Last selling date yyyy-MM-dd, empty for active items |
| 18 | `private_label_flag` | `STRING` | Y for SynthMart own brand items, N otherwise |
| 19 | `attributes_json` | `STRING` | Item attributes (size, colour, flavour, organic) as a JSON object text |
| P | `ingest_dt` | `STRING` | Landing date of the snapshot (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.price_history_raw`

Approved price changes from the pricing system as delivered (comma delimited), store level or chain-wide

- **DDL:** `sql/ddl/raw/030_raw_merchandising.hql`
- **Written by:** `store_analytics.ingestion.merch_supply_ingest:PriceHistoryIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/staging/stg_price_history_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StagePriceHistoryJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits |
| 2 | `store_id` | `STRING` | Store the price applies to (S + 4 digits) or ALL for a chain-wide price |
| 3 | `price_type` | `STRING` | Price type: REGULAR, MARKDOWN or CLEARANCE |
| 4 | `price` | `STRING` | Shelf price in store currency, decimal text |
| 5 | `effective_start_date` | `STRING` | First day the price is active, yyyy-MM-dd |
| 6 | `effective_end_date` | `STRING` | Last day the price is active, yyyy-MM-dd, empty for an open ended price |
| 7 | `change_reason` | `STRING` | Reason entered by the pricing analyst (cost change, competitive, seasonal, clearance) |
| 8 | `change_ts` | `STRING` | Approval time of the change in the pricing system, yyyy-MM-dd HH:mm:ss |
| P | `ingest_dt` | `STRING` | Landing date of the change file (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.promotions_raw`

Promotion calendar from the promotion planning tool as delivered (JSON lines), one document per version

- **DDL:** `sql/ddl/raw/030_raw_merchandising.hql`
- **Written by:** `store_analytics.ingestion.promotions_ingest:PromotionsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `store_analytics.engineering.staging.stage_promotions:StagePromotionsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, maintenance, promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `promo_id` | `STRING` | Promotion id, PRM + 6 digits |
| 2 | `promo_name` | `STRING` | Marketing name of the promotion |
| 3 | `promo_type` | `STRING` | Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER |
| 4 | `discount_value` | `DOUBLE` | Mechanic parameter: percent for PCT_OFF, amount for AMT_OFF and BUNDLE, multiplier for LOYALTY_MULTIPLIER |
| 5 | `start_date` | `STRING` | First day of the promotion, yyyy-MM-dd |
| 6 | `end_date` | `STRING` | Last day of the promotion (inclusive), yyyy-MM-dd |
| 7 | `channels` | `ARRAY<STRING>` | Channels the promotion runs in: STORE, WEB, APP |
| 8 | `eligible_skus` | `ARRAY<STRING>` | SKUs covered by the promotion as exported by the planning tool |
| 9 | `eligible_stores` | `ARRAY<STRING>` | Stores covered by the promotion, empty for a chain-wide promotion |
| 10 | `funding_supplier_id` | `STRING` | Supplier co-funding the promotion, SUP + 5 digits, null when funded by SynthMart |
| 11 | `budget_amt` | `DOUBLE` | Planned markdown budget of the promotion in USD |
| 12 | `terms` | `MAP<STRING,STRING>` | Additional terms (min_qty, max_per_customer, coupon_code), keys depend on promo_type |
| P | `ingest_dt` | `STRING` | Landing date of the promotion file (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.inventory_snapshot_raw`

Nightly WMS inventory position per location and SKU as delivered (fixed width, parsed with RegexSerDe)

- **DDL:** `sql/ddl/raw/040_raw_supply_chain.hql`
- **Written by:** `store_analytics.ingestion.inventory_snapshot_ingest:InventorySnapshotIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/staging/stg_inventory_snapshot_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StageInventorySnapshotJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_id` | `STRING` | Location id (5 chars): store S + 4 digits, or DC01 to DC04 with a trailing space |
| 2 | `sku_id` | `STRING` | Item SKU (10 chars), SKU + 7 digits |
| 3 | `on_hand_qty` | `STRING` | Units physically on hand (7 chars, zero padded), negative values arrive with a leading minus |
| 4 | `on_order_qty` | `STRING` | Units on open purchase orders not yet shipped (7 chars, zero padded) |
| 5 | `in_transit_qty` | `STRING` | Units shipped to the location and not yet received (7 chars, zero padded) |
| 6 | `reserved_qty` | `STRING` | Units reserved for open online orders and store transfers (7 chars, zero padded) |
| 7 | `safety_stock_qty` | `STRING` | Safety stock target maintained by replenishment (7 chars, zero padded) |
| 8 | `snapshot_ts` | `STRING` | WMS snapshot time (19 chars) yyyy-MM-dd HH:mm:ss in location local time |
| 9 | `location_type` | `STRING` | Location type (5 chars, space padded): STORE or DC |
| P | `snapshot_dt` | `STRING` | WMS business date of the snapshot (YYYY-MM-DD), taken from the file name (partition column) |

## `synth_raw.shipments_raw`

DC to store shipment lines from the transport management system as delivered (comma delimited)

- **DDL:** `sql/ddl/raw/040_raw_supply_chain.hql`
- **Written by:** `store_analytics.ingestion.merch_supply_ingest:ShipmentsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/staging/stg_shipments_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StageShipmentsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `shipment_id` | `STRING` | Shipment id, SHP + 9 digits |
| 2 | `po_number` | `STRING` | Purchase order the shipped units were bought on, PO + 8 digits |
| 3 | `supplier_id` | `STRING` | Supplier of the goods, SUP + 5 digits |
| 4 | `origin_dc_id` | `STRING` | Shipping distribution centre, DC01 to DC04 |
| 5 | `dest_store_id` | `STRING` | Receiving store, S + 4 digits |
| 6 | `sku_id` | `STRING` | Shipped item SKU, SKU + 7 digits |
| 7 | `shipped_qty` | `STRING` | Units dispatched from the DC, integer text |
| 8 | `received_qty` | `STRING` | Units scanned at the store, empty until the receipt is posted |
| 9 | `ship_ts` | `STRING` | Dispatch time at the DC, yyyy-MM-dd HH:mm:ss |
| 10 | `expected_arrival_date` | `STRING` | Promised delivery date at the store, yyyy-MM-dd |
| 11 | `received_ts` | `STRING` | Receipt posting time at the store, yyyy-MM-dd HH:mm:ss, empty while in transit |
| 12 | `carrier_cd` | `STRING` | Carrier code CRR01 to CRR05 |
| 13 | `shipment_status` | `STRING` | IN_TRANSIT, RECEIVED, PARTIAL, CANCELLED or DELAYED |
| P | `ingest_dt` | `STRING` | Landing date of the shipment file (YYYY-MM-DD) registered by the ingestion job (partition column) |

## `synth_raw.returns_raw`

Customer returns from stores and the online returns desk as delivered (pipe delimited)

- **DDL:** `sql/ddl/raw/040_raw_supply_chain.hql`
- **Written by:** `store_analytics.ingestion.merch_supply_ingest:ReturnsIngestJob`, `store_analytics.ingestion.raw_partition_register:RegisterRawPartitionsJob`
- **Read by:** `sql/staging/stg_returns_load.hql`, `store_analytics.engineering.staging.stage_returns:StageReturnsJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `return_id` | `STRING` | Return id, RTN + 9 digits |
| 2 | `original_txn_id` | `STRING` | POS transaction of the original sale, empty for online orders and returns without receipt |
| 3 | `original_order_id` | `STRING` | Webstore order of the original sale, empty for store sales |
| 4 | `store_id` | `STRING` | Store that accepted the return, S0900 for parcels returned to the online DC |
| 5 | `sku_id` | `STRING` | Returned item SKU, SKU + 7 digits |
| 6 | `return_qty` | `STRING` | Units returned, positive integer text |
| 7 | `refund_amt` | `STRING` | Refund paid to the customer in store currency, decimal text |
| 8 | `return_reason_cd` | `STRING` | DAMAGED, DEFECTIVE, NOT_AS_DESCRIBED, WRONG_SIZE, WRONG_ITEM, LATE_DELIVERY, CHANGED_MIND, NO_RECEIPT or OTHER |
| 9 | `return_ts` | `STRING` | Time the return was processed, yyyy-MM-dd HH:mm:ss in store local time |
| 10 | `channel` | `STRING` | Channel of the original sale: STORE, WEB or APP |
| 11 | `condition_cd` | `STRING` | Item condition at return: NEW, OPENED or DAMAGED |
| 12 | `restock_flag` | `STRING` | Y when the item goes back to sellable stock, N otherwise |
| P | `ingest_dt` | `STRING` | Landing date of the returns file (YYYY-MM-DD) registered by the ingestion job (partition column) |

