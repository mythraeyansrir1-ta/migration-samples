-- =====================================================================================================================
-- sql/ddl/raw/040_raw_supply_chain.hql
--
-- Raw supply chain feeds: WMS inventory snapshot, DC to store shipments, customer returns.
--
--   table                   feed (FEED_CODE)                         landing file pattern          format
--   ----------------------  ---------------------------------------  ----------------------------  ----------------------
--   inventory_snapshot_raw  inventory_snapshot (WMS_INV_SNAP)        WMS_INV_SNAP_<yyyymmdd>.txt   fixed width, 74 chars
--   shipments_raw           shipments (SHIPMENTS)                    SHIPMENTS_<yyyymmdd>.csv      ',' delimited + header
--   returns_raw             returns (RETURNS)                        RETURNS_<yyyymmdd>.dat        '|' delimited + header
--
-- The inventory snapshot is partitioned by snapshot_dt (the WMS business date of the snapshot), the other two by
-- ingest_dt like every other feed. stg_inventory_snapshot and stg_shipments are loaded from these tables by
-- sql/staging/stg_inventory_snapshot_load.hql and sql/staging/stg_shipments_load.hql (run by stage_sql_driven.py).
--
-- Change history
--   2019-06-17  RBW  RDE-201   returns_raw
--   2020-06-08  RBW  RDE-733   inventory_snapshot_raw on RegexSerDe for the WMS fixed width extract
--   2020-07-13  RBW  RDE-760   shipments_raw
--   2021-02-22  KMB  RDE-1060  returns_raw.original_order_id for online returns
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
--   2022-11-14  RBW  RDE-1952  WMS 2.0 layout: location_type widened from 3 to 5 characters (record length 72 to 74)
-- =====================================================================================================================

USE synth_raw;

-- ---------------------------------------------------------------------------------------------------------------------
-- inventory_snapshot_raw
--   Grain    : one 74 character line per location and SKU with stock or open orders, no header, no delimiter
--   Volume   : ~95M lines per snapshot (1,200 stores and 4 DCs)
--   Layout   : store_id(5) sku_id(10) on_hand_qty(7) on_order_qty(7) in_transit_qty(7) reserved_qty(7)
--              safety_stock_qty(7) snapshot_ts(19) location_type(5). Quantities are right aligned and zero padded,
--              ids and codes are left aligned and space padded. Lines that do not match the regex come back as
--              all-NULL rows, the staging load counts and rejects them.
--   Notes    : RegexSerDe only deserializes, the table can be read but never written by Hive.
--   Readers  : sql/staging/stg_inventory_snapshot_load.hql (run by StageInventorySnapshotJob)
--   Sample   : S0101SKU0000101000004200000240000000000000300000182024-01-15 02:00:00STORE
--              (DC lines carry DC01 to DC04 plus one space as store_id and DC plus three spaces as location_type)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.inventory_snapshot_raw (
    store_id                STRING      COMMENT 'Location id (5 chars): store S + 4 digits, or DC01 to DC04 with a trailing space',
    sku_id                  STRING      COMMENT 'Item SKU (10 chars), SKU + 7 digits',
    on_hand_qty             STRING      COMMENT 'Units physically on hand (7 chars, zero padded), negative values arrive with a leading minus',
    on_order_qty            STRING      COMMENT 'Units on open purchase orders not yet shipped (7 chars, zero padded)',
    in_transit_qty          STRING      COMMENT 'Units shipped to the location and not yet received (7 chars, zero padded)',
    reserved_qty            STRING      COMMENT 'Units reserved for open online orders and store transfers (7 chars, zero padded)',
    safety_stock_qty        STRING      COMMENT 'Safety stock target maintained by replenishment (7 chars, zero padded)',
    snapshot_ts             STRING      COMMENT 'WMS snapshot time (19 chars) yyyy-MM-dd HH:mm:ss in location local time',
    location_type           STRING      COMMENT 'Location type (5 chars, space padded): STORE or DC'
)
COMMENT 'Nightly WMS inventory position per location and SKU as delivered (fixed width, parsed with RegexSerDe)'
PARTITIONED BY (
    snapshot_dt             STRING      COMMENT 'WMS business date of the snapshot (YYYY-MM-DD), taken from the file name'
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
    'input.regex'='^(.{5})(.{10})(.{7})(.{7})(.{7})(.{7})(.{7})(.{19})(.{5})$'
)
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/inventory_snapshot'
TBLPROPERTIES (
    'synthmart.feed'='inventory_snapshot',
    'synthmart.feed_code'='WMS_INV_SNAP',
    'synthmart.record_length'='74'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- shipments_raw
--   Grain    : one line per shipment and SKU, re-sent on every status change until RECEIVED or CANCELLED
--   Volume   : ~1.5M lines per day
--   Notes    : received_qty and received_ts stay empty while the shipment is in transit. The staging load keeps
--              the latest status per shipment_id and sku_id and derives transit_days and is_late.
--   Readers  : sql/staging/stg_shipments_load.hql (run by StageShipmentsJob)
--   Sample   : SHP000184522,PO00045123,SUP00012,DC01,S0101,SKU0000101,240,,2024-01-14 22:15:00,2024-01-16,,CRR02,IN_TRANSIT
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.shipments_raw (
    shipment_id             STRING      COMMENT 'Shipment id, SHP + 9 digits',
    po_number               STRING      COMMENT 'Purchase order the shipped units were bought on, PO + 8 digits',
    supplier_id             STRING      COMMENT 'Supplier of the goods, SUP + 5 digits',
    origin_dc_id            STRING      COMMENT 'Shipping distribution centre, DC01 to DC04',
    dest_store_id           STRING      COMMENT 'Receiving store, S + 4 digits',
    sku_id                  STRING      COMMENT 'Shipped item SKU, SKU + 7 digits',
    shipped_qty             STRING      COMMENT 'Units dispatched from the DC, integer text',
    received_qty            STRING      COMMENT 'Units scanned at the store, empty until the receipt is posted',
    ship_ts                 STRING      COMMENT 'Dispatch time at the DC, yyyy-MM-dd HH:mm:ss',
    expected_arrival_date   STRING      COMMENT 'Promised delivery date at the store, yyyy-MM-dd',
    received_ts             STRING      COMMENT 'Receipt posting time at the store, yyyy-MM-dd HH:mm:ss, empty while in transit',
    carrier_cd              STRING      COMMENT 'Carrier code CRR01 to CRR05',
    shipment_status         STRING      COMMENT 'IN_TRANSIT, RECEIVED, PARTIAL, CANCELLED or DELAYED'
)
COMMENT 'DC to store shipment lines from the transport management system as delivered (comma delimited)'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the shipment file (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/shipments'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='shipments',
    'synthmart.feed_code'='SHIPMENTS'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- returns_raw
--   Grain    : one line per return and returned SKU
--   Volume   : ~250k lines per day, 3x in the two weeks after Christmas
--   Notes    : store returns reference original_txn_id, online returns reference original_order_id, returns
--              without receipt carry neither (return_reason_cd NO_RECEIPT).
--   Readers  : engineering/staging/stage_returns.py, sql/staging/stg_returns_load.hql (legacy Hive path)
--   Sample   : RTN000052311|TS01012024011000007||S0101|SKU0000415|1|19.99|WRONG_SIZE|2024-01-15 11:05:31|STORE|NEW|Y
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.returns_raw (
    return_id               STRING      COMMENT 'Return id, RTN + 9 digits',
    original_txn_id         STRING      COMMENT 'POS transaction of the original sale, empty for online orders and returns without receipt',
    original_order_id       STRING      COMMENT 'Webstore order of the original sale, empty for store sales',
    store_id                STRING      COMMENT 'Store that accepted the return, S0900 for parcels returned to the online DC',
    sku_id                  STRING      COMMENT 'Returned item SKU, SKU + 7 digits',
    return_qty              STRING      COMMENT 'Units returned, positive integer text',
    refund_amt              STRING      COMMENT 'Refund paid to the customer in store currency, decimal text',
    return_reason_cd        STRING      COMMENT 'DAMAGED, DEFECTIVE, NOT_AS_DESCRIBED, WRONG_SIZE, WRONG_ITEM, LATE_DELIVERY, CHANGED_MIND, NO_RECEIPT or OTHER',
    return_ts               STRING      COMMENT 'Time the return was processed, yyyy-MM-dd HH:mm:ss in store local time',
    channel                 STRING      COMMENT 'Channel of the original sale: STORE, WEB or APP',
    condition_cd            STRING      COMMENT 'Item condition at return: NEW, OPENED or DAMAGED',
    restock_flag            STRING      COMMENT 'Y when the item goes back to sellable stock, N otherwise'
)
COMMENT 'Customer returns from stores and the online returns desk as delivered (pipe delimited)'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the returns file (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '|'
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/returns'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='returns',
    'synthmart.feed_code'='RETURNS'
);

-- RDE-1952: environments created before WMS 2.0 still carry the 72 character regex, the statement is idempotent
ALTER TABLE synth_raw.inventory_snapshot_raw SET SERDEPROPERTIES (
    'input.regex'='^(.{5})(.{10})(.{7})(.{7})(.{7})(.{7})(.{7})(.{19})(.{5})$'
);
ALTER TABLE synth_raw.inventory_snapshot_raw SET TBLPROPERTIES ('synthmart.record_length'='74');

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.inventory_snapshot_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.shipments_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.returns_raw SET TBLPROPERTIES ('synthmart.pii'='false');
