-- =====================================================================================================================
-- sql/ddl/000_create_databases.hql
--
-- Databases of the SynthMart Retail Analytics Data Mart (cluster cdh-prod, Hive 2.1 on CDH 6.3).
-- Run this file first, then the layer files in numeric order (raw 0xx, stage 1xx, core 2xx, features 3xx,
-- mart 4xx, audit 5xx). Every statement here is idempotent and safe to re-run.
--
--   database         contents                                                   location
--   ---------------  ---------------------------------------------------------  ----------------------------------------
--   synth_raw        external tables laid over landed feed files                tables carry their own LOCATION
--   synth_stage      managed Parquet, typed and de-duplicated feeds             default Hive warehouse directory
--   synth_core       external Parquet dimensions and facts                      /data/synthmart/warehouse/core
--   synth_features   external Parquet feature tables                            /data/synthmart/warehouse/features
--   synth_mart       managed Parquet marts, served to reporting through Impala  default Hive warehouse directory
--   synth_audit      job run log, DQ results, reconciliation, SLA breach log    default Hive warehouse directory
--
-- core and features are external so that a DROP TABLE (or a broken DDL deploy) never deletes the conformed data,
-- see docs/adr/ADR-001-external-parquet-core-tables.md. Sentry roles and grants are not managed in this repository,
-- they live in the platform access repository (PLAT-2210).
--
-- Change history
--   2019-02-18  AKT  RDE-101   initial databases synth_raw, synth_stage, synth_core, synth_mart
--   2020-09-07  TNG  RDE-866   synth_features for customer and product feature tables
--   2021-01-25  DZE  RDE-1015  CDH 6.3 upgrade: synth_core and synth_features moved under /data/synthmart/warehouse
--   2021-03-15  PQS  RDE-1102  synth_audit for job audit, DQ results and the SLA breach log
--   2023-09-11  HVL  RDE-2290  retention database properties aligned with retention.* in config/base.yaml
-- =====================================================================================================================

-- ---------------------------------------------------------------------------------------------------------------------
-- raw layer
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_raw
COMMENT 'Raw layer: external tables over files delivered by upstream systems, one table per feed, columns as delivered'
WITH DBPROPERTIES ('synthmart.layer'='raw', 'synthmart.owner'='retail-data-engineering', 'synthmart.retention.days'='400');

-- ---------------------------------------------------------------------------------------------------------------------
-- stage layer
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_stage
COMMENT 'Staging layer: typed, cleansed and de-duplicated copies of each feed, one partition per business date'
WITH DBPROPERTIES ('synthmart.layer'='stage', 'synthmart.owner'='retail-data-engineering', 'synthmart.retention.days'='120');

-- ---------------------------------------------------------------------------------------------------------------------
-- core layer (conformed dimensions and facts)
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_core
COMMENT 'Core layer: conformed SCD1 and SCD2 dimensions and the sales, returns, inventory, loyalty and web facts'
LOCATION '/data/synthmart/warehouse/core'
WITH DBPROPERTIES ('synthmart.layer'='core', 'synthmart.owner'='retail-data-engineering', 'synthmart.retention.days'='2555');

-- ---------------------------------------------------------------------------------------------------------------------
-- feature layer
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_features
COMMENT 'Feature layer: customer, product, store, basket and pricing features consumed by scoring, analytics and marts'
LOCATION '/data/synthmart/warehouse/features'
WITH DBPROPERTIES ('synthmart.layer'='features', 'synthmart.owner'='retail-data-engineering');

-- ---------------------------------------------------------------------------------------------------------------------
-- mart layer
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_mart
COMMENT 'Mart layer: reporting tables and Impala views for dashboards, finance, merchandising and CRM consumers'
WITH DBPROPERTIES ('synthmart.layer'='mart', 'synthmart.owner'='retail-data-engineering');

-- ---------------------------------------------------------------------------------------------------------------------
-- audit layer
-- ---------------------------------------------------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS synth_audit
COMMENT 'Audit layer: job run log, data quality results, row count reconciliation and SLA breach tracking'
WITH DBPROPERTIES ('synthmart.layer'='audit', 'synthmart.owner'='retail-data-engineering', 'synthmart.retention.days'='730');

-- RDE-1734: reporting asked for a marker so the Tableau metadata crawler only lists the Impala serving database
ALTER DATABASE synth_mart SET DBPROPERTIES ('synthmart.impala.serving'='true');

-- RDE-2290: features follow the core retention except the daily customer snapshots (see drop_expired_partitions.hql)
ALTER DATABASE synth_features SET DBPROPERTIES ('synthmart.retention.days'='2555');
