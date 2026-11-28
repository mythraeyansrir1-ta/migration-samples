-- =====================================================================================================================
-- sql/ddl/raw/020_raw_customer_digital.hql
--
-- Raw customer and digital feeds: CRM customer CDC, SynthRewards loyalty events, website / app clickstream.
--
--   table                    feed (FEED_CODE)                 landing file pattern                      format
--   -----------------------  -------------------------------  ----------------------------------------  ----------------
--   customer_master_raw      customer_master (CUST_CDC)       CUST_CDC_<yyyymmdd>.dat[.gz]              '|' + header
--   loyalty_events_raw       loyalty_events (LOYALTY_EVENTS)  LOYALTY_EVENTS_<yyyymmdd>.avro            Avro container
--   clickstream_events_raw   clickstream (CLICKSTREAM)        CLICKSTREAM_<yyyymmdd>_<hh>.json[.gz]     JSON lines, hourly
--
-- customer_master_raw holds clear-text PII. Access is restricted to the ingestion service account and the
-- rde_pii_reader role. Staging hashes e-mail and phone and keeps only the birth year (stage_customer_cdc.py).
-- Fresh environment: run the whole file. The "one-time upgrades" block at the end fails on re-run against an
-- existing environment ("duplicate column") after all CREATE statements have completed, which is expected.
--
-- Change history
--   2019-03-25  AKT  RDE-118   customer_master_raw, full daily CRM extract
--   2019-11-04  SPN  RDE-377   clickstream_events_raw, hourly partitions from the web collector
--   2020-02-10  LCH  RDE-512   loyalty_events_raw on Avro with the schema file under /apps/synthmart/schemas
--   2020-04-20  MRV  RDE-640   CRM switched from full extracts to CDC (cdc_op, cdc_ts), full extract kept as fallback
--   2021-09-13  SPN  RDE-1388  clickstream properties map (collector SDK 5)
--   2022-08-08  LCH  RDE-1780  PII tagging for the data catalog crawler
--   2023-03-06  LCH  RDE-2102  loyalty_event.avsc v3 (reason_cd), schema file replaced, no DDL change needed
-- =====================================================================================================================

USE synth_raw;

-- ---------------------------------------------------------------------------------------------------------------------
-- customer_master_raw
--   Grain    : one record per CRM change (CDC) for a customer, several changes per customer and day are possible
--   Volume   : ~250k changes per day, ~40M records when the full extract fallback runs
--   Notes    : CrmCustomerFullExtractJob (ingestion/jdbc_extracts.py) writes a full snapshot into the same layout
--              when the CDC export is broken, every record of such a partition then carries cdc_op = I.
--              Out-of-order cdc_ts across files is normal, staging keeps the latest change per customer_ref.
--   Readers  : engineering/staging/stage_customer_cdc.py
--   Sample   : CRM00012345|L000123456|Ava|Testerson|ava.testerson@example.com|555-0100|1988-04-12|F|1 Sample Street|
--              Harbor City|R01|10001|US|2019-06-01|GOLD|Y|S0101|U|2024-01-15 03:12:44.120   (one line in the file)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.customer_master_raw (
    customer_ref            STRING      COMMENT 'CRM customer reference, CRM + 8 digits, business key of the customer',
    loyalty_id              STRING      COMMENT 'SynthRewards member id, L + 9 digits, empty for CRM contacts without a loyalty account',
    first_name              STRING      COMMENT 'Given name as captured in CRM, free text (PII)',
    last_name               STRING      COMMENT 'Family name as captured in CRM, free text (PII)',
    email                   STRING      COMMENT 'Contact e-mail address (PII), hashed and reduced to its domain in staging',
    phone                   STRING      COMMENT 'Contact phone number in any format (PII), normalised and hashed in staging',
    birth_date              STRING      COMMENT 'Date of birth yyyy-MM-dd (PII), only the birth year is kept downstream',
    gender_cd               STRING      COMMENT 'Self declared gender: F, M, X or U (unknown)',
    address_line1           STRING      COMMENT 'Street address line of the home address (PII)',
    city                    STRING      COMMENT 'City of the home address',
    region_cd               STRING      COMMENT 'SynthMart region of the home address (R01 to R04), empty outside the store footprint',
    postal_cd               STRING      COMMENT 'Postal or ZIP code of the home address',
    country_cd              STRING      COMMENT 'ISO alpha-2 country of the home address, US or CA',
    enrollment_date         STRING      COMMENT 'SynthRewards enrollment date yyyy-MM-dd, empty for non members',
    loyalty_tier            STRING      COMMENT 'Current loyalty tier: BASIC, SILVER, GOLD or PLATINUM',
    marketing_opt_in        STRING      COMMENT 'Marketing consent as Y or N text, absent consent is treated as N',
    preferred_store_id      STRING      COMMENT 'Home store chosen by the member, S + 4 digits',
    cdc_op                  STRING      COMMENT 'Change type from the CRM CDC export: I insert, U update, D delete',
    cdc_ts                  STRING      COMMENT 'Commit time of the change in CRM, yyyy-MM-dd HH:mm:ss.SSS in UTC'
)
COMMENT 'CRM customer master change records (CDC) as delivered, clear-text PII, all columns text'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the CDC file (YYYY-MM-DD) registered by the ingestion job'
)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY '|'
    LINES TERMINATED BY '\n'
    NULL DEFINED AS ''
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/customer_master'
TBLPROPERTIES (
    'skip.header.line.count'='1',
    'synthmart.feed'='customer_master',
    'synthmart.feed_code'='CUST_CDC'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- loyalty_events_raw
--   Grain    : one Avro record per points movement or tier change on a member account
--   Volume   : ~6M events per day (EARN dominates), EXPIRE runs once a month and adds ~15M events
--   Notes    : Hive takes the columns from the schema file named in avro.schema.url, the column list below is
--              kept for the data dictionary and must match /apps/synthmart/schemas/loyalty_event.avsc.
--              New avsc versions only add optional fields, LoyaltyEventsIngestJob checks compatibility first.
--   Readers  : engineering/staging/stage_loyalty.py
--   Sample   : hdfs_download/landing/loyalty_events/20240115/ (JSON encoded copy of the Avro records) and
--              hdfs_download/schemas/loyalty_event.avsc
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.loyalty_events_raw (
    event_id                STRING      COMMENT 'Loyalty platform event id, 32 hex characters',
    loyalty_id              STRING      COMMENT 'SynthRewards member id, L + 9 digits',
    event_type              STRING      COMMENT 'Points movement type: EARN, REDEEM, EXPIRE, ADJUST or TIER_CHANGE',
    points                  BIGINT      COMMENT 'Signed points: positive for EARN, negative for REDEEM and EXPIRE, either sign for ADJUST, 0 for TIER_CHANGE',
    event_ts                STRING      COMMENT 'Event time in UTC as ISO-8601 text',
    txn_id                  STRING      COMMENT 'POS transaction or webstore order that produced the event, null for expiries and manual adjustments',
    store_id                STRING      COMMENT 'Store of the triggering transaction, null for online and batch events',
    channel                 STRING      COMMENT 'Channel of the triggering transaction: STORE, WEB or APP, null for batch events',
    reason_cd               STRING      COMMENT 'Reason for ADJUST and EXPIRE events (goodwill, fraud reversal, inactivity), code list owned by the loyalty team',
    tier_before             STRING      COMMENT 'Loyalty tier before a TIER_CHANGE event, null for other event types',
    tier_after              STRING      COMMENT 'Loyalty tier after a TIER_CHANGE event, null for other event types'
)
COMMENT 'SynthRewards loyalty events exported by the loyalty platform as Avro, one record per points movement'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the export (YYYY-MM-DD) registered by the ingestion job'
)
STORED AS AVRO
LOCATION '/data/synthmart/raw/loyalty_events'
TBLPROPERTIES (
    'avro.schema.url'='hdfs://nameservice1/apps/synthmart/schemas/loyalty_event.avsc',
    'synthmart.feed'='loyalty_events',
    'synthmart.feed_code'='LOYALTY_EVENTS'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- clickstream_events_raw
--   Grain    : one JSON document per tracked web or app event
--   Volume   : ~120M events per day (~5M per hour at peak), ~35% of them from bots and monitoring probes
--   Notes    : two partition levels, the collector delivers one file per hour. ClickstreamIngestJob registers the
--              hour partition, the daily raw partition maintenance adds all 24 hours up front.
--              Bot traffic is not filtered here, staging flags it (is_bot) from the user agent.
--   Readers  : engineering/staging/stage_clickstream.py
--   Sample   : hdfs_download/landing/clickstream/20240115/ (one event per line)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS synth_raw.clickstream_events_raw (
    event_id                STRING      COMMENT 'Collector event id, 32 hex characters, unique per event',
    event_ts                STRING      COMMENT 'Client event time in UTC, ISO-8601 text with milliseconds',
    anonymous_id            STRING      COMMENT 'First-party cookie or app install id, anon- + 12 hex characters',
    loyalty_id              STRING      COMMENT 'SynthRewards member id when the visitor is logged in, null otherwise',
    event_type              STRING      COMMENT 'page_view, product_view, search, add_to_cart, remove_from_cart, checkout_start, purchase or login',
    page_url                STRING      COMMENT 'Full page URL including the query string',
    referrer_url            STRING      COMMENT 'HTTP referrer URL, null for direct traffic and app events',
    sku_id                  STRING      COMMENT 'Product of product_view and cart events, null otherwise',
    search_term             STRING      COMMENT 'Search box text of search events, null otherwise',
    order_id                STRING      COMMENT 'Webstore order number of purchase events, null otherwise',
    user_agent              STRING      COMMENT 'Raw HTTP user agent, used for device, browser and bot classification in staging',
    geo                     STRUCT<country_cd:STRING,region_cd:STRING,city:STRING> COMMENT 'Geo lookup done by the collector (country, SynthMart region, city), client addresses are not delivered'
)
COMMENT 'Website and app clickstream events as delivered by the collector (JSON lines), hourly files'
PARTITIONED BY (
    ingest_dt               STRING      COMMENT 'Landing date of the hourly file (YYYY-MM-DD, UTC)',
    ingest_hour             STRING      COMMENT 'Landing hour of the file, two digits 00 to 23 (UTC)'
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/synthmart/raw/clickstream'
TBLPROPERTIES (
    'synthmart.feed'='clickstream',
    'synthmart.feed_code'='CLICKSTREAM'
);

-- ---------------------------------------------------------------------------------------------------------------------
-- catalog tagging (RDE-1780)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.customer_master_raw SET TBLPROPERTIES (
    'synthmart.pii'='true',
    'synthmart.pii.columns'='first_name,last_name,email,phone,birth_date,address_line1'
);
ALTER TABLE synth_raw.clickstream_events_raw SET TBLPROPERTIES ('synthmart.pii'='false');
ALTER TABLE synth_raw.loyalty_events_raw SET TBLPROPERTIES ('synthmart.pii'='false');

-- =====================================================================================================================
-- one-time upgrades (already applied in qa and prod, see header)
-- =====================================================================================================================

-- RDE-1388: collector SDK 5 sends a free form properties object, files before 2021-09 read it as NULL
ALTER TABLE synth_raw.clickstream_events_raw ADD COLUMNS (
    properties              MAP<STRING,STRING> COMMENT 'Free form event properties (campaign, experiment, list position), keys vary by event type'
) CASCADE;
