-- =====================================================================================================================
-- sql/maintenance/compute_stats_impala.sql                                                (Impala 3.2, impala-shell)
--
-- Table and column statistics for the tables Impala serves, plus HDFS caching of the hot reporting tables.
-- Runs after the nightly marts (scripts/impala_refresh.sh --compute-stats) and again in the monthly maintenance.
--
-- Parameters: none. Incremental stats only scan partitions that have no incremental stats yet, so the nightly
-- run touches the new and the rewritten partitions only. A partition rewritten by Hive or Spark keeps its old
-- stats until the refresh drops them, which is why invalidate_refresh_impala.sql must run first.
--
--   impala-shell -i impalad-lb.cdh.synthmart.example:21000 -k --ssl -f sql/maintenance/compute_stats_impala.sql
--
-- Not covered here:
--   bridge_price_promo_daily, fact_inventory_daily   too many partitions x columns for incremental stats in the
--                                                    catalogd heap, sampled full stats plus extrapolation instead
--   synth_audit.sla_breach_log                       Hive ACID table, Impala does not read it
--   raw and stage tables                             not queried through Impala
--
-- HDFS caching: the pool mart_pool (60 GB, replication 2) is created by the platform team. Partitions added by
-- Hive or Spark do not inherit the table caching directive, so the cache statements are re-applied after every
-- load. Pool usage is visible with hdfs cacheadmin -listPools -stats.
--
-- Change history
--   2020-12-14  HVL  RDE-990   first version (marts only)
--   2021-05-31  ORF  RDE-1210  exec_kpi_dashboard and daily_store_sales cached in mart_pool
--   2021-10-18  RBW  RDE-1450  core facts read by the inventory and flash reports
--   2022-09-05  DZE  RDE-1840  incremental stats, full stats on fact_sales_line took 3 hours
--   2024-04-15  DZE  RDE-2455  sampled stats with extrapolation for the bridge and inventory facts
-- =====================================================================================================================

SET REQUEST_POOL=root.synthmart.reporting;
SET MEM_LIMIT=12g;
SET SYNC_DDL=1;

-- ---------------------------------------------------------------------------------------------------------------------
-- marts
-- ---------------------------------------------------------------------------------------------------------------------
COMPUTE INCREMENTAL STATS synth_mart.daily_store_sales;
COMPUTE INCREMENTAL STATS synth_mart.weekly_category_performance;
COMPUTE INCREMENTAL STATS synth_mart.exec_kpi_dashboard;
COMPUTE INCREMENTAL STATS synth_mart.inventory_health;
COMPUTE INCREMENTAL STATS synth_mart.margin_summary;
COMPUTE INCREMENTAL STATS synth_mart.promo_effectiveness;
COMPUTE INCREMENTAL STATS synth_mart.demand_forecast;
COMPUTE INCREMENTAL STATS synth_mart.market_basket_recommendations;
COMPUTE INCREMENTAL STATS synth_mart.customer_360;
COMPUTE INCREMENTAL STATS synth_mart.customer_model_scores;

-- ---------------------------------------------------------------------------------------------------------------------
-- core facts used by the flash and exception reports
-- ---------------------------------------------------------------------------------------------------------------------
COMPUTE INCREMENTAL STATS synth_core.fact_sales_txn;
COMPUTE INCREMENTAL STATS synth_core.fact_sales_line;
COMPUTE INCREMENTAL STATS synth_core.fact_returns;

-- sampled full stats, row counts of newer partitions are extrapolated (impala.enable.stats.extrapolation)
COMPUTE STATS synth_core.bridge_price_promo_daily TABLESAMPLE SYSTEM(2);
COMPUTE STATS synth_core.fact_inventory_daily TABLESAMPLE SYSTEM(5);

-- ---------------------------------------------------------------------------------------------------------------------
-- dimensions (small, unpartitioned, full stats)
-- ---------------------------------------------------------------------------------------------------------------------
COMPUTE STATS synth_core.dim_store;
COMPUTE STATS synth_core.dim_product;
COMPUTE STATS synth_core.dim_supplier;
COMPUTE STATS synth_core.dim_promotion;

-- ---------------------------------------------------------------------------------------------------------------------
-- HDFS caching of the hot reporting tables
-- ---------------------------------------------------------------------------------------------------------------------
ALTER TABLE synth_mart.exec_kpi_dashboard SET CACHED IN 'mart_pool' WITH REPLICATION = 2;
ALTER TABLE synth_mart.daily_store_sales SET CACHED IN 'mart_pool' WITH REPLICATION = 2;
ALTER TABLE synth_mart.inventory_health SET CACHED IN 'mart_pool';
ALTER TABLE synth_core.dim_store SET CACHED IN 'mart_pool' WITH REPLICATION = 3;
ALTER TABLE synth_core.dim_product SET CACHED IN 'mart_pool';

-- summary for the job log
SHOW TABLE STATS synth_mart.daily_store_sales;
SHOW COLUMN STATS synth_mart.exec_kpi_dashboard;
