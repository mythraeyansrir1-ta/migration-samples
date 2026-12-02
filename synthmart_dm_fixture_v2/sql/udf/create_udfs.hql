-- Permanent Hive UDFs used by the IQ extracts and the RM dashboards (fictional jar).
-- Run: beeline -u "$HIVE_JDBC_URL" -f sql/udf/create_udfs.hql
-- Spark jobs register temporary copies at runtime (iq_pipelines/udf_registration.py).

CREATE FUNCTION IF NOT EXISTS SYNTH_MART.mask_acct
    AS 'com.synthcorp.hive.udf.MaskAcct'
    USING JAR 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.3.jar';

CREATE FUNCTION IF NOT EXISTS SYNTH_MART.score_band
    AS 'com.synthcorp.hive.udf.ScoreBand'
    USING JAR 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.3.jar';

CREATE FUNCTION IF NOT EXISTS SYNTH_MART.fiscal_period
    AS 'com.synthcorp.hive.udf.FiscalPeriod'
    USING JAR 'hdfs://synthns/user/hive/udfs/synth-hive-udfs-1.3.jar';

-- quick check
-- SELECT SYNTH_MART.mask_acct(acct_id), SYNTH_MART.fiscal_period(open_dt) FROM SYNTH_CORE.core_account_dim LIMIT 5;
