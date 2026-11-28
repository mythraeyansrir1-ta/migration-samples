# `synth_stage` — data dictionary

Staging layer. Managed Parquet tables holding typed, cleansed and de-duplicated copies of each feed, partitioned by business date.

_Generated from the DDL in `sql/ddl/` and `sql/views/` (column comments) and from job metadata in `src/`; regenerate after schema changes instead of editing by hand._

| Object | Type | Storage | Partitioned by | Buckets | Location / engine |
|---|---|---|---|---|---|
| [`stg_pos_transactions`](#synth_stagestg_pos_transactions) | managed | PARQUET | business_dt | — | `/user/hive/warehouse/synth_stage.db/stg_pos_transactions` |
| [`stg_pos_line_items`](#synth_stagestg_pos_line_items) | managed | PARQUET | business_dt | — | `/user/hive/warehouse/synth_stage.db/stg_pos_line_items` |
| [`stg_ecom_orders`](#synth_stagestg_ecom_orders) | managed | PARQUET | order_dt | — | `/user/hive/warehouse/synth_stage.db/stg_ecom_orders` |
| [`stg_clickstream_events`](#synth_stagestg_clickstream_events) | managed | PARQUET | event_dt | — | `/user/hive/warehouse/synth_stage.db/stg_clickstream_events` |
| [`stg_returns`](#synth_stagestg_returns) | managed | PARQUET | return_dt | — | `/user/hive/warehouse/synth_stage.db/stg_returns` |
| [`stg_customer_cdc`](#synth_stagestg_customer_cdc) | managed | PARQUET | ingest_dt | — | `/user/hive/warehouse/synth_stage.db/stg_customer_cdc` |
| [`stg_loyalty_events`](#synth_stagestg_loyalty_events) | managed | PARQUET | event_dt | — | `/user/hive/warehouse/synth_stage.db/stg_loyalty_events` |
| [`stg_product`](#synth_stagestg_product) | managed | PARQUET | — | — | `/user/hive/warehouse/synth_stage.db/stg_product` |
| [`stg_price_history`](#synth_stagestg_price_history) | managed | PARQUET | ingest_dt | — | `/user/hive/warehouse/synth_stage.db/stg_price_history` |
| [`stg_promotions`](#synth_stagestg_promotions) | managed | PARQUET | — | — | `/user/hive/warehouse/synth_stage.db/stg_promotions` |
| [`stg_inventory_snapshot`](#synth_stagestg_inventory_snapshot) | managed | PARQUET | snapshot_dt | — | `/user/hive/warehouse/synth_stage.db/stg_inventory_snapshot` |
| [`stg_shipments`](#synth_stagestg_shipments) | managed | PARQUET | ship_dt | — | `/user/hive/warehouse/synth_stage.db/stg_shipments` |
| [`stg_store`](#synth_stagestg_store) | managed | PARQUET | — | — | `/user/hive/warehouse/synth_stage.db/stg_store` |
| [`stg_fx_rates`](#synth_stagestg_fx_rates) | managed | PARQUET | rate_dt | — | `/user/hive/warehouse/synth_stage.db/stg_fx_rates` |

## `synth_stage.stg_pos_transactions`

Typed and de-duplicated StoreLine POS receipt headers, one row per txn_id and business date

- **DDL:** `sql/ddl/stage/100_stage_sales_digital.hql`
- **Written by:** `sql/staging/stg_pos_transactions_load.hql`, `store_analytics.engineering.staging.stage_pos_transactions:StagePosTransactionsJob`
- **Read by:** `sql/staging/stg_pos_line_items_load.hql`, `sql/staging/stg_pos_transactions_load.hql`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.staging.stage_pos_line_items:StagePosLineItemsJob`, `store_analytics.engineering.staging.stage_pos_transactions:StagePosTransactionsJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `txn_id` | `STRING` | POS transaction id: T + store_id + yyyymmdd + 5-digit register sequence |
| 2 | `store_id` | `STRING` | Selling store id, S + 4 digits |
| 3 | `register_id` | `STRING` | Register (lane) id, R + 2 digits |
| 4 | `txn_ts` | `TIMESTAMP` | Receipt close time in store local time |
| 5 | `cashier_id` | `STRING` | Cashier employee number, E + 6 digits |
| 6 | `loyalty_id` | `STRING` | SynthRewards member id, null for anonymous sales (blank values are nulled) |
| 7 | `txn_type` | `STRING` | Receipt type: SALE, RETURN, VOID or NO_SALE |
| 8 | `tender_type` | `STRING` | Main tender: CASH, CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET or STORE_CREDIT |
| 9 | `item_count` | `INT` | Number of items printed on the receipt |
| 10 | `subtotal_amt` | `DECIMAL(18,2)` | Sum of line extended prices before transaction discounts, transaction currency |
| 11 | `discount_amt` | `DECIMAL(18,2)` | Transaction level discount, positive, transaction currency |
| 12 | `tax_amt` | `DECIMAL(18,2)` | Sales tax charged on the receipt, transaction currency |
| 13 | `total_amt` | `DECIMAL(18,2)` | Amount due: subtotal_amt - discount_amt + tax_amt, transaction currency |
| 14 | `currency_cd` | `STRING` | ISO currency of the amounts, USD or CAD |
| 15 | `source_system` | `STRING` | Originating system, POS_STORELINE |
| 16 | `record_hash` | `STRING` | Hash of the business columns, used for change detection of re-sent receipts |
| 17 | `dup_count` | `INT` | Number of copies of this txn_id received for the business date, 1 when unique, latest copy kept |
| 18 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) the kept copy was read from |
| 19 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `business_dt` | `STRING` | StoreLine business date of the receipt (YYYY-MM-DD) (partition column) |

## `synth_stage.stg_pos_line_items`

Typed StoreLine POS receipt lines, one row per receipt line and business date

- **DDL:** `sql/ddl/stage/100_stage_sales_digital.hql`
- **Written by:** `sql/maintenance/compact_small_files.hql`, `sql/staging/stg_pos_line_items_load.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.staging.stage_pos_line_items:StagePosLineItemsJob`
- **Read by:** `sql/maintenance/compact_small_files.hql`, `sql/staging/stg_pos_line_items_load.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.staging.stage_pos_line_items:StagePosLineItemsJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `txn_id` | `STRING` | POS transaction id, joins to stg_pos_transactions on txn_id and business_dt |
| 2 | `line_nbr` | `INT` | Line sequence on the receipt starting at 1 |
| 3 | `store_id` | `STRING` | Selling store id, S + 4 digits |
| 4 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits |
| 5 | `upc` | `STRING` | UPC normalised to 12 digits, left padded with zeros |
| 6 | `qty` | `INT` | Units on the line, negative on return lines |
| 7 | `unit_price` | `DECIMAL(18,2)` | Shelf price per unit at time of sale, transaction currency |
| 8 | `ext_price` | `DECIMAL(18,2)` | Extended price qty x unit_price, transaction currency |
| 9 | `line_discount_amt` | `DECIMAL(18,2)` | Discount applied to the line at the register, positive, transaction currency |
| 10 | `promo_id` | `STRING` | Promotion applied at the register, PRM + 6 digits, null when none |
| 11 | `tax_code` | `STRING` | Tax class of the item: STD, FOOD, EXEMPT or RX |
| 12 | `return_flag` | `BOOLEAN` | True for return lines (Y in the raw feed) |
| 13 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) the line was read from |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `business_dt` | `STRING` | StoreLine business date of the receipt (YYYY-MM-DD) (partition column) |

## `synth_stage.stg_ecom_orders`

Typed webstore and app orders with nested items, latest status snapshot per order

- **DDL:** `sql/ddl/stage/100_stage_sales_digital.hql`
- **Written by:** `store_analytics.engineering.staging.stage_ecom_orders:StageEcomOrdersJob`
- **Read by:** `store_analytics.analytics.attribution_model:AttributionModelJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.engineering.core.web_sessionization:WebSessionizationJob`, `store_analytics.engineering.staging.stage_ecom_orders:StageEcomOrdersJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance, web_analytics

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `order_id` | `STRING` | Webstore order number, W + 10 digits |
| 2 | `order_ts` | `TIMESTAMP` | Order placement time (UTC) |
| 3 | `customer_ref` | `STRING` | CRM customer reference, null for guest checkout |
| 4 | `loyalty_id` | `STRING` | SynthRewards member id, null for non members |
| 5 | `channel` | `STRING` | Ordering channel: WEB or APP |
| 6 | `ship_to` | `STRUCT<CITY:STRING,REGION_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Delivery address: city, SynthMart region, postal code, ISO country |
| 7 | `items` | `ARRAY<STRUCT<SKU_ID:STRING,QTY:INT,UNIT_PRICE:DECIMAL(18,2),DISCOUNT_AMT:DECIMAL(18,2),PROMO_ID:STRING>>` | Ordered items in cart order, amounts cast to DECIMAL(18,2) |
| 8 | `item_count` | `INT` | Item count of the order derived from the items array |
| 9 | `payment_method` | `STRING` | Payment method taken from the payment struct (CREDIT, DEBIT, GIFT_CARD, MOBILE_WALLET) |
| 10 | `payment_amt` | `DECIMAL(18,2)` | Captured payment amount in order currency |
| 11 | `currency_cd` | `STRING` | ISO currency of the order, USD or CAD |
| 12 | `order_status` | `STRING` | Order status of the latest snapshot received for the order |
| 13 | `fulfillment_store_id` | `STRING` | Fulfilling store or DC, S0900 for the online fulfilment DC |
| 14 | `device_type` | `STRING` | Client device class from device_info: desktop, mobile, tablet or bot |
| 15 | `app_version` | `STRING` | App version from device_info, null for browser orders |
| 16 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) of the kept snapshot |
| 17 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `order_dt` | `STRING` | Order date (YYYY-MM-DD) of order_ts in UTC (partition column) |

## `synth_stage.stg_clickstream_events`

Enriched website and app clickstream events with page type, device, browser and bot flag

- **DDL:** `sql/ddl/stage/100_stage_sales_digital.hql`
- **Written by:** `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.staging.stage_clickstream:StageClickstreamJob`
- **Read by:** `sql/maintenance/compact_small_files.hql`, `store_analytics.engineering.compaction_job:CompactionJob`, `store_analytics.engineering.core.web_sessionization:WebSessionizationJob`, `store_analytics.engineering.staging.stage_clickstream:StageClickstreamJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** data_quality, maintenance, web_analytics

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `event_id` | `STRING` | Collector event id, 32 hex characters, unique after de-duplication |
| 2 | `event_ts` | `TIMESTAMP` | Client event time (UTC) |
| 3 | `anonymous_id` | `STRING` | First-party cookie or app install id, anon- + 12 hex characters |
| 4 | `loyalty_id` | `STRING` | SynthRewards member id when the visitor is logged in, null otherwise |
| 5 | `event_type` | `STRING` | page_view, product_view, search, add_to_cart, remove_from_cart, checkout_start, purchase or login |
| 6 | `page_url` | `STRING` | Page URL as delivered by the collector |
| 7 | `page_type` | `STRING` | Page class: HOME, CATEGORY, PRODUCT, SEARCH, CART, CHECKOUT, CONFIRMATION, ACCOUNT or OTHER (sa_page_type) |
| 8 | `referrer_domain` | `STRING` | Host name of the referrer URL, null for direct traffic (sa_referrer_domain) |
| 9 | `sku_id` | `STRING` | Product of product_view and cart events, null otherwise |
| 10 | `search_term` | `STRING` | Search text of search events, null otherwise |
| 11 | `order_id` | `STRING` | Webstore order number of purchase events, null otherwise |
| 12 | `device_type` | `STRING` | Device class from the user agent: desktop, mobile, tablet or bot (sa_device_type) |
| 13 | `browser` | `STRING` | Browser family from the user agent (sa_browser) |
| 14 | `geo_country_cd` | `STRING` | ISO alpha-2 country of the collector geo lookup |
| 15 | `geo_region_cd` | `STRING` | SynthMart region of the collector geo lookup |
| 16 | `properties` | `MAP<STRING,STRING>` | Free form event properties as delivered, empty map for events before SDK 5 |
| 17 | `is_bot` | `BOOLEAN` | True for crawler and monitoring traffic (sa_is_bot), kept for traffic reporting |
| 18 | `ingest_dt` | `STRING` | Raw partition date (YYYY-MM-DD) the event was read from |
| 19 | `ingest_hour` | `STRING` | Raw partition hour (00 to 23) the event was read from |
| 20 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `event_dt` | `STRING` | Event date (YYYY-MM-DD) of event_ts in UTC (partition column) |

## `synth_stage.stg_returns`

Typed customer returns from stores and the online returns desk, one row per return and SKU

- **DDL:** `sql/ddl/stage/100_stage_sales_digital.hql`
- **Written by:** `sql/staging/stg_returns_load.hql`, `store_analytics.engineering.staging.stage_returns:StageReturnsJob`
- **Read by:** `sql/staging/stg_returns_load.hql`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.engineering.staging.stage_returns:StageReturnsJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** daily_sales, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `return_id` | `STRING` | Return id, RTN + 9 digits |
| 2 | `original_txn_id` | `STRING` | POS transaction of the original sale, null for online orders and returns without receipt |
| 3 | `original_order_id` | `STRING` | Webstore order of the original sale, null for store sales |
| 4 | `store_id` | `STRING` | Store that accepted the return, S0900 for parcels returned to the online DC |
| 5 | `sku_id` | `STRING` | Returned item SKU |
| 6 | `return_qty` | `INT` | Units returned, positive |
| 7 | `refund_amt` | `DECIMAL(18,2)` | Refund paid to the customer in store currency |
| 8 | `return_reason_cd` | `STRING` | Return reason code, codes outside the agreed list are mapped to OTHER |
| 9 | `return_ts` | `TIMESTAMP` | Time the return was processed, store local time |
| 10 | `channel` | `STRING` | Channel of the original sale: STORE, WEB or APP |
| 11 | `condition_cd` | `STRING` | Item condition at return: NEW, OPENED or DAMAGED |
| 12 | `restock_flag` | `BOOLEAN` | True when the item goes back to sellable stock |
| 13 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) the return was read from |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `return_dt` | `STRING` | Date (YYYY-MM-DD) of return_ts (partition column) |

## `synth_stage.stg_customer_cdc`

Standardised and masked CRM customer changes, latest change per customer and ingest date

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `store_analytics.engineering.staging.stage_customer_cdc:StageCustomerCdcJob`
- **Read by:** `store_analytics.engineering.core.dim_customer_scd2:DimCustomerScd2Job`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `customer_ref` | `STRING` | CRM customer reference, CRM + 8 digits, business key of the customer |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id, null for contacts without a loyalty account |
| 3 | `first_name` | `STRING` | Given name, trimmed and title cased (PII, restricted) |
| 4 | `last_name` | `STRING` | Family name, trimmed and title cased (PII, restricted) |
| 5 | `email_hash` | `STRING` | Salted SHA-256 of the lower cased e-mail address (sa_hash_pii) |
| 6 | `email_domain` | `STRING` | Domain part of the e-mail address in lower case (sa_email_domain) |
| 7 | `phone_hash` | `STRING` | Salted SHA-256 of the normalised phone number (sa_normalize_phone then sa_hash_pii) |
| 8 | `birth_year` | `INT` | Year of birth taken from birth_date, null when missing or implausible |
| 9 | `gender_cd` | `STRING` | Self declared gender: F, M, X or U |
| 10 | `address` | `STRUCT<LINE1:STRING,CITY:STRING,REGION_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Home address assembled from the raw address columns |
| 11 | `enrollment_date` | `DATE` | SynthRewards enrollment date, null for non members |
| 12 | `loyalty_tier` | `STRING` | Loyalty tier: BASIC, SILVER, GOLD or PLATINUM |
| 13 | `marketing_opt_in` | `BOOLEAN` | Marketing consent, false when the source left it empty |
| 14 | `preferred_store_id` | `STRING` | Home store chosen by the member, S + 4 digits |
| 15 | `cdc_op` | `STRING` | Change type of the kept change: I insert, U update, D delete |
| 16 | `cdc_ts` | `TIMESTAMP` | CRM commit time of the kept change (UTC) |
| 17 | `record_hash` | `STRING` | Hash of the tracked attributes, the SCD2 build compares it to detect real changes |
| 18 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `ingest_dt` | `STRING` | Landing date (YYYY-MM-DD) of the CDC file the change came from (partition column) |

## `synth_stage.stg_loyalty_events`

Typed SynthRewards loyalty events, one row per event

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `store_analytics.engineering.staging.stage_loyalty:StageLoyaltyEventsJob`
- **Read by:** `store_analytics.engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob`, `store_analytics.engineering.staging.stage_loyalty:StageLoyaltyEventsJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.row_count_reconciler:RowCountReconciliationJob`
- **Pipelines:** customer_360, data_quality, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `event_id` | `STRING` | Loyalty platform event id, unique after de-duplication |
| 2 | `loyalty_id` | `STRING` | SynthRewards member id, L + 9 digits |
| 3 | `event_type` | `STRING` | Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE |
| 4 | `points` | `BIGINT` | Signed points movement, negative for REDEEM and EXPIRE |
| 5 | `event_ts` | `TIMESTAMP` | Event time (UTC) |
| 6 | `txn_id` | `STRING` | POS transaction or webstore order that produced the event, null for batch events |
| 7 | `store_id` | `STRING` | Store of the triggering transaction, null for online and batch events |
| 8 | `channel` | `STRING` | Channel of the triggering transaction: STORE, WEB or APP |
| 9 | `reason_cd` | `STRING` | Reason code of ADJUST and EXPIRE events |
| 10 | `tier_before` | `STRING` | Loyalty tier before a TIER_CHANGE event |
| 11 | `tier_after` | `STRING` | Loyalty tier after a TIER_CHANGE event |
| 12 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) the event was read from |
| 13 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |
| P | `event_dt` | `STRING` | Event date (YYYY-MM-DD) of event_ts in UTC (partition column) |

## `synth_stage.stg_product`

Typed product catalog, latest snapshot, one row per SKU

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `store_analytics.engineering.staging.stage_product:StageProductJob`
- **Read by:** `store_analytics.engineering.core.dim_product_scd2:DimProductScd2Job`, `store_analytics.engineering.staging.stage_product:StageProductJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits, business key of the product |
| 2 | `upc` | `STRING` | Primary UPC of the item, 12 digits |
| 3 | `product_name` | `STRING` | Item description from the merchandising system |
| 4 | `brand` | `STRING` | Brand name, SynthMart Select for private label items |
| 5 | `dept_cd` | `STRING` | Department code D10 to D80 |
| 6 | `dept_name` | `STRING` | Department name, for example GROCERY or ELECTRONICS |
| 7 | `category_cd` | `STRING` | Category code C + 4 digits |
| 8 | `category_name` | `STRING` | Category name |
| 9 | `subcategory_cd` | `STRING` | Subcategory code S + 6 digits |
| 10 | `subcategory_name` | `STRING` | Subcategory name |
| 11 | `supplier_id` | `STRING` | Primary supplier, SUP + 5 digits |
| 12 | `unit_cost` | `DECIMAL(18,4)` | Current landed unit cost in USD |
| 13 | `list_price` | `DECIMAL(18,2)` | Regular chain-wide shelf price in USD |
| 14 | `uom` | `STRING` | Selling unit of measure: EA, KG, LB or PK |
| 15 | `pack_size` | `INT` | Units per selling pack |
| 16 | `launch_date` | `DATE` | First date the item may be sold |
| 17 | `discontinue_date` | `DATE` | Last selling date, null for active items |
| 18 | `private_label_flag` | `BOOLEAN` | True for SynthMart own brand items |
| 19 | `attributes` | `MAP<STRING,STRING>` | Item attributes parsed from attributes_json, empty when the JSON is invalid |
| 20 | `record_hash` | `STRING` | Hash of the tracked attributes, compared by the SCD2 build |
| 21 | `ingest_dt` | `STRING` | Raw partition (snapshot landing date YYYY-MM-DD) this row came from |
| 22 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |

## `synth_stage.stg_price_history`

Typed price changes per SKU and store or chain-wide, full history

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `sql/staging/stg_price_history_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StagePriceHistoryJob`
- **Read by:** `sql/staging/stg_price_history_load.hql`, `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`, `store_analytics.engineering.staging.stage_sql_driven:StagePriceHistoryJob`
- **Pipelines:** promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits |
| 2 | `store_id` | `STRING` | Store the price applies to (S + 4 digits) or ALL for a chain-wide price |
| 3 | `price_type` | `STRING` | Price type: REGULAR, MARKDOWN or CLEARANCE |
| 4 | `price` | `DECIMAL(18,2)` | Shelf price in store currency |
| 5 | `effective_start_date` | `DATE` | First day the price is active |
| 6 | `effective_end_date` | `DATE` | Last day the price is active (inclusive) |
| 7 | `change_reason` | `STRING` | Reason entered by the pricing analyst |
| 8 | `change_ts` | `TIMESTAMP` | Approval time of the change in the pricing system |
| 9 | `is_chain_wide` | `BOOLEAN` | True when store_id is ALL |
| 10 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging load |
| P | `ingest_dt` | `STRING` | Landing date (YYYY-MM-DD) of the change file (partition column) |

## `synth_stage.stg_promotions`

Typed promotion calendar, latest version per promotion

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `store_analytics.engineering.staging.stage_promotions:StagePromotionsJob`
- **Read by:** `store_analytics.engineering.core.dim_promotion_builder:DimPromotionBuildJob`, `store_analytics.engineering.core.price_promo_bridge:PricePromoBridgeJob`, `store_analytics.engineering.staging.stage_promotions:StagePromotionsJob`
- **Pipelines:** promo_pricing

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `promo_id` | `STRING` | Promotion id, PRM + 6 digits |
| 2 | `promo_name` | `STRING` | Marketing name of the promotion |
| 3 | `promo_type` | `STRING` | Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER |
| 4 | `discount_value` | `DECIMAL(18,4)` | Mechanic parameter: percent, amount or loyalty multiplier depending on promo_type |
| 5 | `start_date` | `DATE` | First day of the promotion |
| 6 | `end_date` | `DATE` | Last day of the promotion (inclusive) |
| 7 | `channels` | `ARRAY<STRING>` | Channels the promotion runs in: STORE, WEB, APP |
| 8 | `eligible_skus` | `ARRAY<STRING>` | SKUs covered by the promotion |
| 9 | `eligible_stores` | `ARRAY<STRING>` | Stores covered by the promotion, empty for chain-wide promotions |
| 10 | `funding_supplier_id` | `STRING` | Supplier co-funding the promotion, null when funded by SynthMart |
| 11 | `budget_amt` | `DECIMAL(18,2)` | Planned markdown budget in USD |
| 12 | `terms` | `MAP<STRING,STRING>` | Additional terms, keys depend on promo_type |
| 13 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) of the kept version |
| 14 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging job |

## `synth_stage.stg_inventory_snapshot`

Typed nightly WMS inventory positions per location and SKU

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `sql/staging/stg_inventory_snapshot_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StageInventorySnapshotJob`
- **Read by:** `sql/staging/stg_inventory_snapshot_load.hql`, `store_analytics.engineering.core.fact_inventory_builder:FactInventoryBuildJob`, `store_analytics.engineering.staging.stage_sql_driven:StageInventorySnapshotJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_id` | `STRING` | Location id, trimmed: store S + 4 digits or DC01 to DC04 |
| 2 | `sku_id` | `STRING` | Item SKU, SKU + 7 digits |
| 3 | `on_hand_qty` | `INT` | Units physically on hand, can be negative after unposted sales |
| 4 | `on_order_qty` | `INT` | Units on open purchase orders not yet shipped |
| 5 | `in_transit_qty` | `INT` | Units shipped to the location and not yet received |
| 6 | `reserved_qty` | `INT` | Units reserved for online orders and transfers |
| 7 | `safety_stock_qty` | `INT` | Safety stock target of the location and SKU |
| 8 | `snapshot_ts` | `TIMESTAMP` | WMS snapshot time in location local time |
| 9 | `location_type` | `STRING` | Location type, trimmed: STORE or DC |
| 10 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging load |
| P | `snapshot_dt` | `STRING` | WMS business date of the snapshot (YYYY-MM-DD) (partition column) |

## `synth_stage.stg_shipments`

Typed DC to store shipment lines with transit time and lateness, latest status per line

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `sql/staging/stg_shipments_load.hql`, `store_analytics.engineering.staging.stage_sql_driven:StageShipmentsJob`
- **Read by:** `sql/staging/stg_shipments_load.hql`, `store_analytics.analytics.inventory_health:InventoryHealthJob`, `store_analytics.analytics.replenishment_analysis:ReplenishmentAnalysisJob`, `store_analytics.engineering.staging.stage_sql_driven:StageShipmentsJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, inventory_replenishment, maintenance

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `shipment_id` | `STRING` | Shipment id, SHP + 9 digits |
| 2 | `po_number` | `STRING` | Purchase order the shipped units were bought on, PO + 8 digits |
| 3 | `supplier_id` | `STRING` | Supplier of the goods, SUP + 5 digits |
| 4 | `origin_dc_id` | `STRING` | Shipping distribution centre, DC01 to DC04 |
| 5 | `dest_store_id` | `STRING` | Receiving store, S + 4 digits |
| 6 | `sku_id` | `STRING` | Shipped item SKU |
| 7 | `shipped_qty` | `INT` | Units dispatched from the DC |
| 8 | `received_qty` | `INT` | Units scanned at the store, null while in transit |
| 9 | `ship_ts` | `TIMESTAMP` | Dispatch time at the DC |
| 10 | `expected_arrival_date` | `DATE` | Promised delivery date at the store |
| 11 | `received_ts` | `TIMESTAMP` | Receipt posting time at the store, null while in transit |
| 12 | `carrier_cd` | `STRING` | Carrier code CRR01 to CRR05 |
| 13 | `shipment_status` | `STRING` | IN_TRANSIT, RECEIVED, PARTIAL, CANCELLED or DELAYED |
| 14 | `transit_days` | `INT` | Days from ship_ts to received_ts, or to the load date while still in transit |
| 15 | `is_late` | `BOOLEAN` | True when received after expected_arrival_date or still in transit past it |
| 16 | `ingest_dt` | `STRING` | Raw partition (landing date YYYY-MM-DD) of the kept status |
| 17 | `load_ts` | `TIMESTAMP` | Time the row was written by the staging load |
| P | `ship_dt` | `STRING` | Dispatch date (YYYY-MM-DD) of ship_ts (partition column) |

## `synth_stage.stg_store`

Store master extracted from the ERP over JDBC, one row per store

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `store_analytics.ingestion.jdbc_extracts:StoreMasterJdbcExtractJob`
- **Read by:** `store_analytics.engineering.core.dim_store_builder:DimStoreBuildJob`, `store_analytics.ingestion.jdbc_extracts:StoreMasterJdbcExtractJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`
- **Pipelines:** data_quality, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `store_id` | `STRING` | Store id, S + 4 digits |
| 2 | `store_name` | `STRING` | Store name as maintained in the ERP |
| 3 | `store_format` | `STRING` | Store format: HYPER, SUPER, EXPRESS or ONLINE_DC |
| 4 | `region_cd` | `STRING` | Region: R01 Harbor, R02 Prairie, R03 Summit, R04 Coastal, ONL Online |
| 5 | `district_cd` | `STRING` | Sales district, DS + 3 digits |
| 6 | `address` | `STRUCT<LINE1:STRING,CITY:STRING,STATE_CD:STRING,POSTAL_CD:STRING,COUNTRY_CD:STRING>` | Postal address of the store, state_cd is the state or province |
| 7 | `latitude` | `DOUBLE` | Latitude of the store in decimal degrees |
| 8 | `longitude` | `DOUBLE` | Longitude of the store in decimal degrees |
| 9 | `open_date` | `DATE` | Opening date of the store |
| 10 | `close_date` | `DATE` | Closing date of the store, null for open stores |
| 11 | `sq_footage` | `INT` | Selling area in square feet |
| 12 | `manager_emp_id` | `STRING` | Employee number of the store manager, E + 6 digits |
| 13 | `timezone` | `STRING` | Time zone of the store (IANA name) |
| 14 | `currency_cd` | `STRING` | Store currency: USD, or CAD for the Canadian stores |
| 15 | `extract_ts` | `TIMESTAMP` | Time the JDBC extract read the ERP table |
| 16 | `load_ts` | `TIMESTAMP` | Time the row was written by the extract job |

## `synth_stage.stg_fx_rates`

Daily FX rates from the finance database, gaps filled by carrying the last rate forward

- **DDL:** `sql/ddl/stage/110_stage_customer_merch_supply.hql`
- **Written by:** `sql/staging/stg_fx_rates_backfill.hql`, `store_analytics.ingestion.jdbc_extracts:FxRatesJdbcExtractJob`
- **Read by:** `sql/staging/stg_fx_rates_backfill.hql`, `store_analytics.engineering.core.fact_returns_builder:FactReturnsBuildJob`, `store_analytics.engineering.core.fact_sales_builder:FactSalesBuildJob`, `store_analytics.ingestion.jdbc_extracts:FxRatesJdbcExtractJob`, `store_analytics.legacy.v1_fact_sales_builder:V1FactSalesBuildJob`, `store_analytics.monitoring.dq_runner:DataQualityJob`, `store_analytics.monitoring.partition_health_checker:DataFreshnessJob`
- **Pipelines:** daily_sales, data_quality, reference_data

| # | Column | Type | Description |
|---|---|---|---|
| 1 | `from_currency_cd` | `STRING` | Source currency of the rate, ISO code (CAD) |
| 2 | `to_currency_cd` | `STRING` | Target currency of the rate, ISO code (USD) |
| 3 | `rate` | `DECIMAL(18,8)` | Units of to_currency_cd for one unit of from_currency_cd |
| 4 | `rate_type` | `STRING` | Rate type as published by finance, closing mid rate for daily rates |
| 5 | `source_ts` | `TIMESTAMP` | Publication time of the rate in the finance database |
| 6 | `is_carried_forward` | `BOOLEAN` | True when the rate was copied from the previous published day |
| 7 | `load_ts` | `TIMESTAMP` | Time the row was written by the extract or the backfill |
| P | `rate_dt` | `STRING` | Calendar date the rate applies to (YYYY-MM-DD) (partition column) |

