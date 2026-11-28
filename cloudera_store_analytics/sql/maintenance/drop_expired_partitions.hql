-- =====================================================================================================================
-- sql/maintenance/drop_expired_partitions.hql
--
-- Monthly partition retention for the raw, stage, core, feature and mart layers (wf_maintenance_monthly, hive2).
-- Audit tables have their own script (audit_retention_purge.hql) because of the ACID SLA log.
--
-- Parameters (beeline --hivevar NAME=VALUE), all cutoffs are exclusive: partitions strictly older are dropped.
--   raw_cutoff_dt        YYYY-MM-DD, run date minus retention.raw_days (400)
--   stage_cutoff_dt      YYYY-MM-DD, run date minus retention.stage_days (120)
--   core_cutoff_dt       YYYY-MM-DD, run date minus retention.core_days (2555), also used for weekly features/marts
--   snapshot_cutoff_dt   YYYY-MM-DD, daily customer and inventory snapshots, run date minus retention.raw_days (400)
--   period_cutoff_id     fiscal period label of core_cutoff_dt, for example FY2017P02 (FY + year + P + 2 digits)
--   month_cutoff         YYYY-MM of core_cutoff_dt, for monthly partitions
--
--   beeline -u <hs2-jdbc-url> --hivevar raw_cutoff_dt=2022-12-11 --hivevar stage_cutoff_dt=2023-09-17 \
--           --hivevar core_cutoff_dt=2017-01-16 --hivevar snapshot_cutoff_dt=2022-12-11 \
--           --hivevar period_cutoff_id=FY2016P12 --hivevar month_cutoff=2017-01 -f drop_expired_partitions.hql
--
-- Partition values are compared as strings, which works because every date partition is YYYY-MM-DD, months are
-- YYYY-MM and fiscal periods carry a two digit period (FY2023P02 sorts before FY2023P10).
-- raw, core and feature tables are EXTERNAL: dropping the partition only removes the metastore entry, the HDFS
-- directories are deleted afterwards by run_maintenance.py --action purge_partitions. Managed stage and mart
-- partitions are removed with PURGE (no trash, the trash quota of the service user is too small for a month).
-- Not purged on purpose: stg_price_history and stg_fx_rates (full history for backfills), dimensions.
--
-- Change history
--   2019-07-01  AKT  RDE-221   first version (raw and stage POS tables)
--   2020-02-03  RBW  RDE-470   returns, inventory and shipments
--   2020-11-30  HVL  RDE-962   mart tables
--   2021-01-25  DZE  RDE-1015  CDH 6.3: PURGE on managed partitions, external data removed by run_maintenance.py
--   2021-11-29  SPN  RDE-1490  clickstream v2 stage table, the old layout is kept on the same retention
--   2022-03-14  TNG  RDE-1625  feature tables, fiscal period and month cutoffs
--   2022-05-23  LCH  RDE-1702  stg_fx_rates excluded, FX backfills need the full history
--   2023-09-11  HVL  RDE-2290  retention aligned with config/base.yaml, snapshot_cutoff_dt for daily snapshots
-- =====================================================================================================================

SET hive.exec.drop.ignorenonexistent=true;
SET mapreduce.job.queuename=root.synthmart.etl;

-- ---------------------------------------------------------------------------------------------------------------------
-- raw (external, retention.raw_days)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_raw.pos_transactions_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.pos_line_items_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.ecom_orders_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.clickstream_events_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.customer_master_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.loyalty_events_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.product_catalog_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.price_history_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.inventory_snapshot_raw DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.shipments_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.promotions_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');
ALTER TABLE synth_raw.returns_raw DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:raw_cutoff_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- stage (managed, retention.stage_days)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_stage.stg_pos_transactions DROP IF EXISTS PARTITION (business_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_pos_line_items DROP IF EXISTS PARTITION (business_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_ecom_orders DROP IF EXISTS PARTITION (order_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_clickstream_events DROP IF EXISTS PARTITION (event_dt < '${hivevar:stage_cutoff_dt}') PURGE;
-- pre-v2 clickstream layout, kept until the 2021 sessionization backfill is signed off (RDE-1490)
ALTER TABLE synth_stage.stg_clickstream_events_old DROP IF EXISTS PARTITION (event_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_customer_cdc DROP IF EXISTS PARTITION (ingest_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_loyalty_events DROP IF EXISTS PARTITION (event_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_inventory_snapshot DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_shipments DROP IF EXISTS PARTITION (ship_dt < '${hivevar:stage_cutoff_dt}') PURGE;
ALTER TABLE synth_stage.stg_returns DROP IF EXISTS PARTITION (return_dt < '${hivevar:stage_cutoff_dt}') PURGE;

-- ---------------------------------------------------------------------------------------------------------------------
-- core facts (external, retention.core_days)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_core.fact_sales_line DROP IF EXISTS PARTITION (sale_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.fact_sales_txn DROP IF EXISTS PARTITION (sale_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.fact_returns DROP IF EXISTS PARTITION (return_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.fact_inventory_daily DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.fact_loyalty_ledger DROP IF EXISTS PARTITION (event_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.fact_web_sessions DROP IF EXISTS PARTITION (session_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_core.bridge_price_promo_daily DROP IF EXISTS PARTITION (calendar_dt < '${hivevar:core_cutoff_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- features (external)
-- daily customer snapshots are ~40M rows each, one year is enough for drift monitoring and model training
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_features.customer_rfm_daily DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:snapshot_cutoff_dt}');
ALTER TABLE synth_features.customer_behavior_features DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:snapshot_cutoff_dt}');
ALTER TABLE synth_features.customer_ltv_history DROP IF EXISTS PARTITION (snapshot_month < '${hivevar:month_cutoff}');
ALTER TABLE synth_features.product_demand_features DROP IF EXISTS PARTITION (week_start_dt < '${hivevar:core_cutoff_dt}');
ALTER TABLE synth_features.store_performance_features DROP IF EXISTS PARTITION (fiscal_period_id < '${hivevar:period_cutoff_id}');
ALTER TABLE synth_features.basket_affinity_pairs DROP IF EXISTS PARTITION (period_id < '${hivevar:period_cutoff_id}');
ALTER TABLE synth_features.price_elasticity_features DROP IF EXISTS PARTITION (as_of_week < '${hivevar:core_cutoff_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- marts (managed)
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_mart.daily_store_sales DROP IF EXISTS PARTITION (sale_dt < '${hivevar:core_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.weekly_category_performance DROP IF EXISTS PARTITION (week_start_dt < '${hivevar:core_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.customer_360 DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:snapshot_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.customer_model_scores DROP IF EXISTS PARTITION (score_dt < '${hivevar:snapshot_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.demand_forecast DROP IF EXISTS PARTITION (forecast_run_dt < '${hivevar:core_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.promo_effectiveness DROP IF EXISTS PARTITION (promo_end_month < '${hivevar:month_cutoff}') PURGE;
ALTER TABLE synth_mart.inventory_health DROP IF EXISTS PARTITION (snapshot_dt < '${hivevar:snapshot_cutoff_dt}') PURGE;
ALTER TABLE synth_mart.margin_summary DROP IF EXISTS PARTITION (fiscal_period_id < '${hivevar:period_cutoff_id}') PURGE;
ALTER TABLE synth_mart.market_basket_recommendations DROP IF EXISTS PARTITION (period_id < '${hivevar:period_cutoff_id}') PURGE;
ALTER TABLE synth_mart.exec_kpi_dashboard DROP IF EXISTS PARTITION (report_dt < '${hivevar:core_cutoff_dt}') PURGE;
