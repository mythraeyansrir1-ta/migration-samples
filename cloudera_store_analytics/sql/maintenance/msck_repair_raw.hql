-- =====================================================================================================================
-- sql/maintenance/msck_repair_raw.hql
--
-- Registers the partitions of the raw (external) tables after the landing files were moved into
-- /data/synthmart/raw/<feed>/. Runs in the daily ingest workflow (wf_ingest_daily, hive2 action) after the ingest
-- fork has joined, as a safety net for partitions the ingestion jobs could not register themselves (metastore
-- timeouts, files copied by hand during incidents, replays).
--
-- Parameters (beeline --hivevar NAME=VALUE):
--   ingest_dt     landing date to register for the hourly clickstream feed, YYYY-MM-DD (required)
--
--   beeline -u <hs2-jdbc-url> --hivevar ingest_dt=2024-01-15 -f sql/maintenance/msck_repair_raw.hql
--
-- Partition discovery walks the whole table directory, which is fine for the daily feeds (a few hundred
-- partitions each) but took more than 20 minutes for the clickstream table with its ~9,000 hourly partitions.
-- The clickstream hours of the day are therefore added explicitly. Backfills of older clickstream days use
-- run_maintenance.py --action msck_repair --tables synth_raw.clickstream_events_raw.
-- When run through Spark (SqlRunner) the repair statements are skipped with a warning, use beeline.
--
-- Change history
--   2019-03-18  AKT  RDE-115   first version (POS tables)
--   2019-11-04  SPN  RDE-377   clickstream hours added explicitly instead of a full repair
--   2020-06-08  RBW  RDE-733   inventory_snapshot_raw (snapshot_dt partitions)
--   2021-01-25  DZE  RDE-1015  CDH 6.3: path validation set to ignore, stray _tmp directories failed the repair
--   2022-03-21  RBW  RDE-1630  repair batch size, the metastore timed out on large catch-up repairs
-- =====================================================================================================================

-- directories that do not look like partitions (_tmp, _SUCCESS markers, _INGEST_STATS) are ignored, not fatal
SET hive.msck.path.validation=ignore;
SET hive.msck.repair.batch.size=500;
SET mapreduce.job.queuename=root.synthmart.etl;

-- ---------------------------------------------------------------------------------------------------------------------
-- daily feeds
-- ---------------------------------------------------------------------------------------------------------------------
MSCK REPAIR TABLE synth_raw.pos_transactions_raw;
MSCK REPAIR TABLE synth_raw.pos_line_items_raw;
MSCK REPAIR TABLE synth_raw.ecom_orders_raw;
MSCK REPAIR TABLE synth_raw.customer_master_raw;
MSCK REPAIR TABLE synth_raw.loyalty_events_raw;
MSCK REPAIR TABLE synth_raw.product_catalog_raw;
MSCK REPAIR TABLE synth_raw.price_history_raw;
MSCK REPAIR TABLE synth_raw.promotions_raw;
MSCK REPAIR TABLE synth_raw.shipments_raw;
MSCK REPAIR TABLE synth_raw.returns_raw;

-- WMS snapshot, partitioned by snapshot_dt instead of ingest_dt
MSCK REPAIR TABLE synth_raw.inventory_snapshot_raw;

-- ---------------------------------------------------------------------------------------------------------------------
-- clickstream: all 24 hours of the landing date. Hours that have not landed yet point to empty directories and
-- read as empty partitions until the hourly ingest moves the file in.
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.clickstream_events_raw ADD IF NOT EXISTS
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='00') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=00'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='01') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=01'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='02') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=02'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='03') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=03'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='04') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=04'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='05') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=05'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='06') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=06'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='07') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=07'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='08') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=08'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='09') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=09'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='10') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=10'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='11') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=11'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='12') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=12'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='13') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=13'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='14') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=14'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='15') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=15'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='16') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=16'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='17') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=17'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='18') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=18'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='19') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=19'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='20') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=20'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='21') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=21'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='22') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=22'
    PARTITION (ingest_dt='${hivevar:ingest_dt}', ingest_hour='23') LOCATION '/data/synthmart/raw/clickstream/ingest_dt=${hivevar:ingest_dt}/ingest_hour=23';

-- quick visibility check for the workflow log, the counts are compared by the reconciliation job anyway
SHOW PARTITIONS synth_raw.pos_transactions_raw PARTITION (ingest_dt='${hivevar:ingest_dt}');
SHOW PARTITIONS synth_raw.clickstream_events_raw PARTITION (ingest_dt='${hivevar:ingest_dt}');
