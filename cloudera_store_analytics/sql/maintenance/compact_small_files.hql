-- =====================================================================================================================
-- sql/maintenance/compact_small_files.hql
--
-- Rewrites one day of the tables that accumulate many small Parquet files into a few large ones, reading and
-- overwriting the same partition. Hive fallback of engineering/compaction_job.py (CompactionJob), used for the
-- tables below because the Hive merge stage handles their nested types without schema surprises.
--
--   table                          small files come from
--   -----------------------------  --------------------------------------------------------------------
--   stg_clickstream_events         hourly refresh of the clickstream workflow (24+ writes per event_dt)
--   stg_pos_line_items             late register syncs appended to the business date
--   fact_sales_line                late arrival rewrites with dynamic partition overwrite
--   job_run_log                    two tiny files per job run (start and finish), ~1,500 runs per day
--   dq_check_results               one small file per DQ run and table
--
-- Parameters (beeline --hivevar NAME=VALUE):
--   compact_dt    partition value to compact, YYYY-MM-DD (required). Use the previous day: the current day is
--                 still being written and a concurrent write would be lost by the overwrite.
--
--   beeline -u <hs2-jdbc-url> --hivevar compact_dt=2024-01-14 -f sql/maintenance/compact_small_files.hql
--
-- The Spark writers must keep spark.sql.parquet.writeLegacyFormat=true, Hive 2.1 cannot read the compact decimal
-- encoding of newer Spark Parquet files and the rewrite would fail on the DECIMAL columns.
-- Column lists are explicit and must follow the DDL order (sql/ddl), the target partition is static.
--
-- Change history
--   2021-02-08  DZE  RDE-1052  first version (job_run_log)
--   2021-12-06  SPN  RDE-1497  stg_clickstream_events after the hourly refresh produced 2,000+ files per day
--   2022-07-11  JDO  RDE-1760  fact_sales_line and stg_pos_line_items
--   2023-02-27  PQS  RDE-2066  dq_check_results
-- =====================================================================================================================

SET hive.execution.engine=mr;
SET mapreduce.job.queuename=root.synthmart.etl;
SET hive.merge.mapfiles=true;
SET hive.merge.mapredfiles=true;
SET hive.merge.sparkfiles=true;
SET hive.merge.smallfiles.avgsize=134217728;
SET hive.merge.size.per.task=268435456;
SET mapreduce.input.fileinputformat.split.minsize=134217728;
SET mapreduce.input.fileinputformat.split.maxsize=268435456;
SET hive.input.format=org.apache.hadoop.hive.ql.io.CombineHiveInputFormat;
SET hive.exec.compress.output=true;
SET parquet.compression=SNAPPY;
SET parquet.block.size=268435456;
SET mapreduce.map.memory.mb=4096;
SET mapreduce.map.java.opts=-Xmx3276m;

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_clickstream_events
-- ---------------------------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_stage.stg_clickstream_events PARTITION (event_dt='${hivevar:compact_dt}')
SELECT
    event_id,
    event_ts,
    anonymous_id,
    loyalty_id,
    event_type,
    page_url,
    page_type,
    referrer_domain,
    sku_id,
    search_term,
    order_id,
    device_type,
    browser,
    geo_country_cd,
    geo_region_cd,
    properties,
    is_bot,
    ingest_dt,
    ingest_hour,
    load_ts
FROM synth_stage.stg_clickstream_events
WHERE event_dt = '${hivevar:compact_dt}';

-- ---------------------------------------------------------------------------------------------------------------------
-- stg_pos_line_items
-- ---------------------------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_stage.stg_pos_line_items PARTITION (business_dt='${hivevar:compact_dt}')
SELECT
    txn_id,
    line_nbr,
    store_id,
    sku_id,
    upc,
    qty,
    unit_price,
    ext_price,
    line_discount_amt,
    promo_id,
    tax_code,
    return_flag,
    ingest_dt,
    load_ts
FROM synth_stage.stg_pos_line_items
WHERE business_dt = '${hivevar:compact_dt}';

-- ---------------------------------------------------------------------------------------------------------------------
-- fact_sales_line (external, the overwrite replaces the files under the partition directory)
-- ---------------------------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_core.fact_sales_line PARTITION (sale_dt='${hivevar:compact_dt}')
SELECT
    sales_line_id,
    txn_id,
    line_nbr,
    channel,
    store_sk,
    store_id,
    product_sk,
    sku_id,
    customer_sk,
    loyalty_id,
    date_sk,
    sale_ts,
    qty,
    unit_price,
    gross_amt,
    line_discount_amt,
    allocated_txn_discount_amt,
    net_amt,
    tax_amt,
    unit_cost,
    cost_amt,
    margin_amt,
    promo_id,
    promo_sk,
    currency_cd,
    fx_rate_to_usd,
    net_amt_usd,
    is_return,
    is_late_arrival,
    source_system,
    load_ts
FROM synth_core.fact_sales_line
WHERE sale_dt = '${hivevar:compact_dt}';

-- ---------------------------------------------------------------------------------------------------------------------
-- job_run_log
-- ---------------------------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_audit.job_run_log PARTITION (run_dt='${hivevar:compact_dt}')
SELECT
    run_id,
    job_name,
    pipeline,
    env,
    status,
    run_date,
    start_ts,
    end_ts,
    duration_sec,
    input_tables,
    output_tables,
    metrics,
    error_message,
    yarn_app_id,
    oozie_workflow_id,
    submitted_by,
    load_ts
FROM synth_audit.job_run_log
WHERE run_dt = '${hivevar:compact_dt}';

-- ---------------------------------------------------------------------------------------------------------------------
-- dq_check_results
-- ---------------------------------------------------------------------------------------------------------------------
INSERT OVERWRITE TABLE synth_audit.dq_check_results PARTITION (check_dt='${hivevar:compact_dt}')
SELECT
    check_id,
    run_id,
    rule_id,
    rule_type,
    table_name,
    column_name,
    severity,
    status,
    observed_value,
    threshold_value,
    failed_row_count,
    total_row_count,
    sample_failures,
    details,
    checked_ts,
    load_ts
FROM synth_audit.dq_check_results
WHERE check_dt = '${hivevar:compact_dt}';
