-- =====================================================================================================================
-- sql/ddl/stage/110_stage_customer_merch_supply.hql
--
-- Staging tables of the customer, merchandising, supply chain and reference feeds. Managed Parquet (snappy).
--
--   table                    partition     writer
--   -----------------------  ------------  -------------------------------------------------------------------------
--   stg_customer_cdc         ingest_dt     StageCustomerCdcJob (engineering/staging/stage_customer_cdc.py)
--   stg_loyalty_events       event_dt      StageLoyaltyEventsJob (engineering/staging/stage_loyalty.py)
--   stg_product              -             StageProductJob (engineering/staging/stage_product.py), full snapshot
--   stg_price_history        ingest_dt     sql/staging/stg_price_history_load.hql, run by StagePriceHistoryJob
--   stg_promotions           -             StagePromotionsJob (engineering/staging/stage_promotions.py), full snapshot
--   stg_inventory_snapshot   snapshot_dt   sql/staging/stg_inventory_snapshot_load.hql, run by StageInventorySnapshotJob
--   stg_shipments            ship_dt       sql/staging/stg_shipments_load.hql, run by StageShipmentsJob
--   stg_store                -             StoreMasterJdbcExtractJob (ingestion/jdbc_extracts.py, erp dbo.store_master)
--   stg_fx_rates             rate_dt       FxRatesJdbcExtractJob (finance fin.daily_fx_rates) and
--                                          sql/staging/stg_fx_rates_backfill.hql (carry forward of missing days)
--
-- The three SQL driven loads run inside Spark through SqlRunner (engineering/staging/stage_sql_driven.py) and can be
-- run through beeline as well, so column order and types here are what the INSERT ... SELECT lists depend on.
-- stg_price_history and stg_fx_rates keep their full history (needed by the price/promo bridge and FX backfills),
-- the other partitioned tables follow the 120 day stage retention.
--
-- Change history
--   2019-05-27  MRV  RDE-145   stg_product, stg_store and stg_customer_cdc (full CRM extract at the time)
--   2019-06-24  RBW  RDE-207   stg_inventory_snapshot and stg_price_history
--   2019-12-09  SPN  RDE-415   stg_promotions
--   2020-02-17  LCH  RDE-515   stg_loyalty_events
--   2020-04-20  MRV  RDE-640   stg_customer_cdc carries cdc_op and cdc_ts, e-mail and phone stored as salted hashes
--   2020-07-20  RBW  RDE-762   stg_shipments with transit_days and is_late
--   2020-11-02  LCH  RDE-955   stg_fx_rates from the finance daily rates
--   2021-10-04  MRV  RDE-1432  amounts DOUBLE to DECIMAL, unit_cost DECIMAL(18,4)
--   2022-02-14  KMB  RDE-1601  auto.purge on the stage tables
--   2022-05-23  LCH  RDE-1702  stg_fx_rates.is_carried_forward for the backfill gap fill
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
-- =====================================================================================================================

USE synth_stage;

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_customer_cdc
--   Grain    : one row per customer_ref and ingest date, latest CDC change of the day (cdc_ts order)
--   Readers  : engineering/core/dim_customer_scd2.py
--   Notes    : e-mail and phone never leave the raw layer in clear text. Names are kept for the CRM service desk
--              exports and are masked again in the marts.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_customer_cdc (
    customer_ref            STRING          COMMENT 'CRM customer reference, CRM + 8 digits, business key of the customer',
    loyalty_id              STRING          COMMENT 'SynthRewards member id, null for contacts without a loyalty account',
    first_name              STRING          COMMENT 'Given name, trimmed and title cased (PII, restricted)',
    last_name               STRING          COMMENT 'Family name, trimmed and title cased (PII, restricted)',
    email_hash              STRING          COMMENT 'Salted SHA-256 of the lower cased e-mail address (sa_hash_pii)',
    email_domain            STRING          COMMENT 'Domain part of the e-mail address in lower case (sa_email_domain)',
    phone_hash              STRING          COMMENT 'Salted SHA-256 of the normalised phone number (sa_normalize_phone then sa_hash_pii)',
    birth_year              INT             COMMENT 'Year of birth taken from birth_date, null when missing or implausible',
    gender_cd               STRING          COMMENT 'Self declared gender: F, M, X or U',
    address                 STRUCT<line1:STRING,city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Home address assembled from the raw address columns',
    enrollment_date         DATE            COMMENT 'SynthRewards enrollment date, null for non members',
    loyalty_tier            STRING          COMMENT 'Loyalty tier: BASIC, SILVER, GOLD or PLATINUM',
    marketing_opt_in        BOOLEAN         COMMENT 'Marketing consent, false when the source left it empty',
    preferred_store_id      STRING          COMMENT 'Home store chosen by the member, S + 4 digits',
    cdc_op                  STRING          COMMENT 'Change type of the kept change: I insert, U update, D delete',
    cdc_ts                  TIMESTAMP       COMMENT 'CRM commit time of the kept change (UTC)',
    record_hash             STRING          COMMENT 'Hash of the tracked attributes, the SCD2 build compares it to detect real changes',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Standardised and masked CRM customer changes, latest change per customer and ingest date'
PARTITIONED BY (
    ingest_dt               STRING          COMMENT 'Landing date (YYYY-MM-DD) of the CDC file the change came from'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_loyalty_events
--   Grain    : one row per loyalty event_id
--   Readers  : engineering/core/fact_loyalty_ledger_builder.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_loyalty_events (
    event_id                STRING          COMMENT 'Loyalty platform event id, unique after de-duplication',
    loyalty_id              STRING          COMMENT 'SynthRewards member id, L + 9 digits',
    event_type              STRING          COMMENT 'Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE',
    points                  BIGINT          COMMENT 'Signed points movement, negative for REDEEM and EXPIRE',
    event_ts                TIMESTAMP       COMMENT 'Event time (UTC)',
    txn_id                  STRING          COMMENT 'POS transaction or webstore order that produced the event, null for batch events',
    store_id                STRING          COMMENT 'Store of the triggering transaction, null for online and batch events',
    channel                 STRING          COMMENT 'Channel of the triggering transaction: STORE, WEB or APP',
    reason_cd               STRING          COMMENT 'Reason code of ADJUST and EXPIRE events',
    tier_before             STRING          COMMENT 'Loyalty tier before a TIER_CHANGE event',
    tier_after              STRING          COMMENT 'Loyalty tier after a TIER_CHANGE event',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) the event was read from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed SynthRewards loyalty events, one row per event'
PARTITIONED BY (
    event_dt                STRING          COMMENT 'Event date (YYYY-MM-DD) of event_ts in UTC'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_product
--   Grain    : one row per sku_id, latest catalog snapshot (table overwritten on every run)
--   Readers  : engineering/core/dim_product_scd2.py
--   Notes    : attributes_json that fails to parse becomes an empty map and is counted in the staging metrics.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_product (
    sku_id                  STRING          COMMENT 'Item SKU, SKU + 7 digits, business key of the product',
    upc                     STRING          COMMENT 'Primary UPC of the item, 12 digits',
    product_name            STRING          COMMENT 'Item description from the merchandising system',
    brand                   STRING          COMMENT 'Brand name, SynthMart Select for private label items',
    dept_cd                 STRING          COMMENT 'Department code D10 to D80',
    dept_name               STRING          COMMENT 'Department name, for example GROCERY or ELECTRONICS',
    category_cd             STRING          COMMENT 'Category code C + 4 digits',
    category_name           STRING          COMMENT 'Category name',
    subcategory_cd          STRING          COMMENT 'Subcategory code S + 6 digits',
    subcategory_name        STRING          COMMENT 'Subcategory name',
    supplier_id             STRING          COMMENT 'Primary supplier, SUP + 5 digits',
    unit_cost               DECIMAL(18,4)   COMMENT 'Current landed unit cost in USD',
    list_price              DECIMAL(18,2)   COMMENT 'Regular chain-wide shelf price in USD',
    uom                     STRING          COMMENT 'Selling unit of measure: EA, KG, LB or PK',
    pack_size               INT             COMMENT 'Units per selling pack',
    launch_date             DATE            COMMENT 'First date the item may be sold',
    discontinue_date        DATE            COMMENT 'Last selling date, null for active items',
    private_label_flag      BOOLEAN         COMMENT 'True for SynthMart own brand items',
    attributes              MAP<STRING,STRING> COMMENT 'Item attributes parsed from attributes_json, empty when the JSON is invalid',
    record_hash             STRING          COMMENT 'Hash of the tracked attributes, compared by the SCD2 build',
    ingest_dt               STRING          COMMENT 'Raw partition (snapshot landing date YYYY-MM-DD) this row came from',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed product catalog, latest snapshot, one row per SKU'
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_price_history
--   Grain    : one row per price change (sku_id, store_id, price_type, effective_start_date)
--   Readers  : engineering/core/price_promo_bridge.py
--   Notes    : never purged, the bridge backfill rebuilds five years of daily prices from this table.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_price_history (
    sku_id                  STRING          COMMENT 'Item SKU, SKU + 7 digits',
    store_id                STRING          COMMENT 'Store the price applies to (S + 4 digits) or ALL for a chain-wide price',
    price_type              STRING          COMMENT 'Price type: REGULAR, MARKDOWN or CLEARANCE',
    price                   DECIMAL(18,2)   COMMENT 'Shelf price in store currency',
    effective_start_date    DATE            COMMENT 'First day the price is active',
    effective_end_date      DATE            COMMENT 'Last day the price is active (inclusive)',
    change_reason           STRING          COMMENT 'Reason entered by the pricing analyst',
    change_ts               TIMESTAMP       COMMENT 'Approval time of the change in the pricing system',
    is_chain_wide           BOOLEAN         COMMENT 'True when store_id is ALL',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging load'
)
COMMENT 'Typed price changes per SKU and store or chain-wide, full history'
PARTITIONED BY (
    ingest_dt               STRING          COMMENT 'Landing date (YYYY-MM-DD) of the change file'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_promotions
--   Grain    : one row per promo_id, latest version received (table overwritten on every run)
--   Readers  : engineering/core/dim_promotion_builder.py, engineering/core/price_promo_bridge.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_promotions (
    promo_id                STRING          COMMENT 'Promotion id, PRM + 6 digits',
    promo_name              STRING          COMMENT 'Marketing name of the promotion',
    promo_type              STRING          COMMENT 'Mechanic: PCT_OFF, AMT_OFF, BOGO, BUNDLE or LOYALTY_MULTIPLIER',
    discount_value          DECIMAL(18,4)   COMMENT 'Mechanic parameter: percent, amount or loyalty multiplier depending on promo_type',
    start_date              DATE            COMMENT 'First day of the promotion',
    end_date                DATE            COMMENT 'Last day of the promotion (inclusive)',
    channels                ARRAY<STRING>   COMMENT 'Channels the promotion runs in: STORE, WEB, APP',
    eligible_skus           ARRAY<STRING>   COMMENT 'SKUs covered by the promotion',
    eligible_stores         ARRAY<STRING>   COMMENT 'Stores covered by the promotion, empty for chain-wide promotions',
    funding_supplier_id     STRING          COMMENT 'Supplier co-funding the promotion, null when funded by SynthMart',
    budget_amt              DECIMAL(18,2)   COMMENT 'Planned markdown budget in USD',
    terms                   MAP<STRING,STRING> COMMENT 'Additional terms, keys depend on promo_type',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) of the kept version',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging job'
)
COMMENT 'Typed promotion calendar, latest version per promotion'
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_inventory_snapshot
--   Grain    : one row per location (store or DC) and SKU and snapshot date
--   Readers  : engineering/core/fact_inventory_builder.py
--   Notes    : fixed width fields arrive space and zero padded, the load trims ids and casts quantities.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_inventory_snapshot (
    store_id                STRING          COMMENT 'Location id, trimmed: store S + 4 digits or DC01 to DC04',
    sku_id                  STRING          COMMENT 'Item SKU, SKU + 7 digits',
    on_hand_qty             INT             COMMENT 'Units physically on hand, can be negative after unposted sales',
    on_order_qty            INT             COMMENT 'Units on open purchase orders not yet shipped',
    in_transit_qty          INT             COMMENT 'Units shipped to the location and not yet received',
    reserved_qty            INT             COMMENT 'Units reserved for online orders and transfers',
    safety_stock_qty        INT             COMMENT 'Safety stock target of the location and SKU',
    snapshot_ts             TIMESTAMP       COMMENT 'WMS snapshot time in location local time',
    location_type           STRING          COMMENT 'Location type, trimmed: STORE or DC',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging load'
)
COMMENT 'Typed nightly WMS inventory positions per location and SKU'
PARTITIONED BY (
    snapshot_dt             STRING          COMMENT 'WMS business date of the snapshot (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_shipments
--   Grain    : one row per shipment_id and sku_id, latest status received
--   Readers  : analytics/inventory_health.py, analytics/replenishment_analysis.py (both read stage directly,
--              there is no shipment fact in core yet)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_shipments (
    shipment_id             STRING          COMMENT 'Shipment id, SHP + 9 digits',
    po_number               STRING          COMMENT 'Purchase order the shipped units were bought on, PO + 8 digits',
    supplier_id             STRING          COMMENT 'Supplier of the goods, SUP + 5 digits',
    origin_dc_id            STRING          COMMENT 'Shipping distribution centre, DC01 to DC04',
    dest_store_id           STRING          COMMENT 'Receiving store, S + 4 digits',
    sku_id                  STRING          COMMENT 'Shipped item SKU',
    shipped_qty             INT             COMMENT 'Units dispatched from the DC',
    received_qty            INT             COMMENT 'Units scanned at the store, null while in transit',
    ship_ts                 TIMESTAMP       COMMENT 'Dispatch time at the DC',
    expected_arrival_date   DATE            COMMENT 'Promised delivery date at the store',
    received_ts             TIMESTAMP       COMMENT 'Receipt posting time at the store, null while in transit',
    carrier_cd              STRING          COMMENT 'Carrier code CRR01 to CRR05',
    shipment_status         STRING          COMMENT 'IN_TRANSIT, RECEIVED, PARTIAL, CANCELLED or DELAYED',
    transit_days            INT             COMMENT 'Days from ship_ts to received_ts, or to the load date while still in transit',
    is_late                 BOOLEAN         COMMENT 'True when received after expected_arrival_date or still in transit past it',
    ingest_dt               STRING          COMMENT 'Raw partition (landing date YYYY-MM-DD) of the kept status',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the staging load'
)
COMMENT 'Typed DC to store shipment lines with transit time and lateness, latest status per line'
PARTITIONED BY (
    ship_dt                 STRING          COMMENT 'Dispatch date (YYYY-MM-DD) of ship_ts'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_store
--   Grain    : one row per store_id (including S0900, the online fulfilment DC), full ERP extract each day
--   Readers  : engineering/core/dim_store_builder.py
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_store (
    store_id                STRING          COMMENT 'Store id, S + 4 digits',
    store_name              STRING          COMMENT 'Store name as maintained in the ERP',
    store_format            STRING          COMMENT 'Store format: HYPER, SUPER, EXPRESS or ONLINE_DC',
    region_cd               STRING          COMMENT 'Region: R01 Harbor, R02 Prairie, R03 Summit, R04 Coastal, ONL Online',
    district_cd             STRING          COMMENT 'Sales district, DS + 3 digits',
    address                 STRUCT<line1:STRING,city:STRING,state_cd:STRING,postal_cd:STRING,country_cd:STRING> COMMENT 'Postal address of the store, state_cd is the state or province',
    latitude                DOUBLE          COMMENT 'Latitude of the store in decimal degrees',
    longitude               DOUBLE          COMMENT 'Longitude of the store in decimal degrees',
    open_date               DATE            COMMENT 'Opening date of the store',
    close_date              DATE            COMMENT 'Closing date of the store, null for open stores',
    sq_footage              INT             COMMENT 'Selling area in square feet',
    manager_emp_id          STRING          COMMENT 'Employee number of the store manager, E + 6 digits',
    timezone                STRING          COMMENT 'Time zone of the store (IANA name)',
    currency_cd             STRING          COMMENT 'Store currency: USD, or CAD for the Canadian stores',
    extract_ts              TIMESTAMP       COMMENT 'Time the JDBC extract read the ERP table',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the extract job'
)
COMMENT 'Store master extracted from the ERP over JDBC, one row per store'
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_fx_rates
--   Grain    : one row per currency pair and rate date
--   Readers  : engineering/core/currency_conversion.py
--   Notes    : finance publishes on bank business days only. The backfill copies the last published rate to the
--              missing days and sets is_carried_forward, so every calendar date has a CAD to USD rate.
-- ---------------------------------------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS synth_stage.stg_fx_rates (
    from_currency_cd        STRING          COMMENT 'Source currency of the rate, ISO code (CAD)',
    to_currency_cd          STRING          COMMENT 'Target currency of the rate, ISO code (USD)',
    rate                    DECIMAL(18,8)   COMMENT 'Units of to_currency_cd for one unit of from_currency_cd',
    rate_type               STRING          COMMENT 'Rate type as published by finance, closing mid rate for daily rates',
    source_ts               TIMESTAMP       COMMENT 'Publication time of the rate in the finance database',
    is_carried_forward      BOOLEAN         COMMENT 'True when the rate was copied from the previous published day',
    load_ts                 TIMESTAMP       COMMENT 'Time the row was written by the extract or the backfill'
)
COMMENT 'Daily FX rates from the finance database, gaps filled by carrying the last rate forward'
PARTITIONED BY (
    rate_dt                 STRING          COMMENT 'Calendar date the rate applies to (YYYY-MM-DD)'
)
STORED AS PARQUET
TBLPROPERTIES ('parquet.compression'='SNAPPY');

-- ---------------------------------------------------------------------------------------------------------------------
-- RDE-1601: skip the HDFS trash when partitions are overwritten or dropped
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_stage.stg_customer_cdc SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_loyalty_events SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_inventory_snapshot SET TBLPROPERTIES ('auto.purge'='true');
ALTER TABLE synth_stage.stg_shipments SET TBLPROPERTIES ('auto.purge'='true');

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_stage.stg_customer_cdc SET TBLPROPERTIES (
    'synthmart.pii'='true',
    'synthmart.pii.columns'='first_name,last_name',
    'synthmart.pii.hashed_columns'='email_hash,phone_hash'
);
ALTER TABLE synth_stage.stg_store SET TBLPROPERTIES ('synthmart.pii'='false');
