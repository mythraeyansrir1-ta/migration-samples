"""SparkSession factory for Spark 2.4 on YARN with the Hive metastore.

Most settings come from config/spark-defaults.conf via spark-submit; the ones
here are the job-level defaults every pipeline relies on.
"""

from pyspark import SparkConf
from pyspark.sql import SparkSession

from synthmart.common.constants import DEFAULT_SHUFFLE_PARTITIONS

DEFAULT_CONF = {
    "spark.sql.shuffle.partitions": str(DEFAULT_SHUFFLE_PARTITIONS),
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.hive.convertMetastoreParquet": "true",
    "spark.sql.parquet.writeLegacyFormat": "true",  # keep decimals readable by Impala / Hive 1.1
    "spark.sql.parquet.int96AsTimestamp": "true",
    "hive.exec.dynamic.partition": "true",
    "hive.exec.dynamic.partition.mode": "nonstrict",
    "hive.exec.max.dynamic.partitions": "5000",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.yarn.executor.memoryOverhead": "2048",
}


def build_conf(app_name, overrides=None):
    conf = SparkConf().setAppName(app_name)
    for key, value in DEFAULT_CONF.items():
        conf.set(key, value)
    for key, value in (overrides or {}).items():
        conf.set(key, str(value))
    return conf


def get_spark(app_name, conf=None, enable_hive=True):
    builder = SparkSession.builder.config(conf=build_conf(app_name, conf))
    if enable_hive:
        builder = builder.enableHiveSupport()
    return builder.getOrCreate()


def get_legacy_contexts(app_name):
    """Return (SparkContext, HiveContext) for modules not yet moved to SparkSession."""
    from pyspark import SparkContext
    from pyspark.sql import HiveContext

    sc = SparkContext.getOrCreate(build_conf(app_name))
    sql_context = HiveContext(sc)
    sql_context.setConf("hive.exec.dynamic.partition.mode", "nonstrict")
    return sc, sql_context


def stop_quietly(spark):
    try:
        spark.stop()
    except Exception:  # pragma: no cover - best effort on shutdown
        pass
