-- Create synthetic databases
-- Synthetic fixture DDL. All names, paths and objects are fictional.
-- Run with: beeline -u "${BEELINE_JDBC_URL}" -f sql/ddl/00_create_databases.hql

CREATE DATABASE IF NOT EXISTS synth_raw
COMMENT 'Landing-zone external tables over delivered files'
LOCATION '/data/landing/_hive/synth_raw.db';

CREATE DATABASE IF NOT EXISTS synth_stage
COMMENT 'Typed, validated staging tables'
LOCATION '/data/curated/stage/_hive/synth_stage.db';

CREATE DATABASE IF NOT EXISTS synth_core
COMMENT 'Conformed dimensions, facts and snapshots'
LOCATION '/warehouse/tablespace/managed/hive/synth_core.db';

CREATE DATABASE IF NOT EXISTS synth_features
COMMENT 'Model features and batch scores'
LOCATION '/user/analytics/features/_hive/synth_features.db';

CREATE DATABASE IF NOT EXISTS synth_mart
COMMENT 'Impala-facing reporting marts'
LOCATION '/warehouse/tablespace/external/hive/synth_mart.db';

CREATE DATABASE IF NOT EXISTS synth_audit
COMMENT 'Job audit, reconciliation and control tables'
LOCATION '/warehouse/tablespace/managed/hive/synth_audit.db';
