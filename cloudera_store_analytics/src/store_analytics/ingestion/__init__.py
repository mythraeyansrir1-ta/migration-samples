"""
Ingestion layer: landing files and JDBC extracts -> ``synth_raw`` (and ``synth_stage`` for
the JDBC reference extracts).

Modules
-------
feed_registry              FeedSpec / JdbcExtractSpec parsed from config/feeds.yaml
file_landing_validator     control records, file name / date / MD5 / volume checks
base_ingest                BaseFileIngestJob template (validate -> read -> reject -> publish -> register)
pos_ingest                 POS transaction headers and lines (StoreLine)
ecom_orders_ingest         web store / app orders (nested JSON)
clickstream_ingest         hourly click events
customer_cdc_ingest        CRM customer CDC
loyalty_events_ingest      SynthRewards ledger events (Avro)
product_catalog_ingest     PIM catalog snapshot (OpenCSV)
merch_supply_ingest        price changes, WMS shipments, returns
inventory_snapshot_ingest  WMS fixed-width inventory snapshot
promotions_ingest          promotion calendar
jdbc_extracts              ERP store master, finance FX rates, CRM full extract
raw_partition_register     registers raw partition directories missing from the metastore
ingest_orchestrator        runs several feeds concurrently on one SparkSession

``legacy_ftp_pull.py`` is a stand-alone Python 2 cron script for the last FTP suppliers and
is not importable from this package.

Every job is reachable through the step registry (group ``ingestion``) and
``jobs/run_ingestion.py --feed <name>``.
"""

FEED_JOB_MODULES = (
    "pos_ingest",
    "ecom_orders_ingest",
    "clickstream_ingest",
    "customer_cdc_ingest",
    "loyalty_events_ingest",
    "product_catalog_ingest",
    "merch_supply_ingest",
    "inventory_snapshot_ingest",
    "promotions_ingest",
    "jdbc_extracts",
    "raw_partition_register",
)
