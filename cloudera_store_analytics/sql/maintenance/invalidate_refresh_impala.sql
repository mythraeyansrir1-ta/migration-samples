-- =====================================================================================================================
-- sql/maintenance/invalidate_refresh_impala.sql                                           (Impala 3.2, impala-shell)
--
-- Makes the Impala catalog see what Hive and Spark wrote overnight. Runs at the end of the daily marts workflow
-- (scripts/impala_refresh.sh) before compute_stats_impala.sql and before the 06:00 report window.
--
-- Parameters (impala-shell --var NAME=VALUE, referenced with the var: prefix):
--   run_dt        business date loaded tonight, YYYY-MM-DD (required)
--
--   impala-shell -i impalad-lb.cdh.synthmart.example:21000 -k --ssl \
--                --var=run_dt=2024-01-15 -f sql/maintenance/invalidate_refresh_impala.sql
--
-- Rules of thumb used below:
--   - objects created or replaced outside Impala (Hive views, tables recreated by a DDL deploy) need a metadata
--     invalidation, a refresh only works on tables Impala already knows
--   - new files in known tables need a refresh, partition level when only one partition changed
--   - tables rewritten over several partitions (late arrivals rewrite up to 7 days back) get a full table refresh,
--     about 40 seconds for fact_sales_line on prod, cheaper than seven partition refreshes with SYNC_DDL
--   - never invalidate whole databases during business hours, catalogd reloads everything lazily and the first
--     dashboard queries time out
-- sla_breach_log is not listed: Impala 3.2 does not read Hive ACID tables.
--
-- Change history
--   2020-12-14  HVL  RDE-990   first version
--   2021-06-14  HVL  RDE-1228  partition level refresh for the append only marts
--   2022-06-27  JDO  RDE-1733  full refresh for the sales facts, late arrivals rewrite older partitions
--   2023-01-16  RBW  RDE-2012  invalidation of the Hive views read by the inventory exception report
-- =====================================================================================================================

SET SYNC_DDL=1;
SET REQUEST_POOL=root.synthmart.reporting;

-- ---------------------------------------------------------------------------------------------------------------------
-- Hive views read through Impala, recreated by the view deploy (DROP + CREATE in Hive)
-- ---------------------------------------------------------------------------------------------------------------------
INVALIDATE METADATA synth_core.v_inventory_position_latest;
INVALIDATE METADATA synth_core.v_product_current;

-- ---------------------------------------------------------------------------------------------------------------------
-- dimensions, overwritten completely by the nightly builds
-- ---------------------------------------------------------------------------------------------------------------------
REFRESH synth_core.dim_store;
REFRESH synth_core.dim_product;
REFRESH synth_core.dim_supplier;
REFRESH synth_core.dim_promotion;

-- ---------------------------------------------------------------------------------------------------------------------
-- facts: late arrivals rewrite older partitions, full table refresh
-- ---------------------------------------------------------------------------------------------------------------------
REFRESH synth_core.fact_sales_line;
REFRESH synth_core.fact_sales_txn;
REFRESH synth_core.fact_returns;
REFRESH synth_core.fact_inventory_daily PARTITION (snapshot_dt='${var:run_dt}');

-- ---------------------------------------------------------------------------------------------------------------------
-- marts
-- ---------------------------------------------------------------------------------------------------------------------
-- mart_daily_store_sales.hql rewrites the last 7 days
REFRESH synth_mart.daily_store_sales;
REFRESH synth_mart.exec_kpi_dashboard PARTITION (report_dt='${var:run_dt}');
REFRESH synth_mart.inventory_health PARTITION (snapshot_dt='${var:run_dt}');
REFRESH synth_mart.customer_360 PARTITION (snapshot_dt='${var:run_dt}');
REFRESH synth_mart.customer_model_scores PARTITION (score_dt='${var:run_dt}', model_family='churn');
REFRESH synth_mart.customer_model_scores PARTITION (score_dt='${var:run_dt}', model_family='propensity');
REFRESH synth_mart.customer_model_scores PARTITION (score_dt='${var:run_dt}', model_family='propensity_legacy');

-- weekly and period end marts, the partition may not exist on most days so the whole table is refreshed
REFRESH synth_mart.weekly_category_performance;
REFRESH synth_mart.margin_summary;
REFRESH synth_mart.demand_forecast;
REFRESH synth_mart.promo_effectiveness;
REFRESH synth_mart.market_basket_recommendations;
