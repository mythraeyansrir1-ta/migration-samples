"""Spark 2.4 session factory, legacy HiveContext access, UDFs and RDD parsing helpers."""

import re

from pyspark import SparkConf
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

SPARK_DEFAULTS = {
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "hive.exec.dynamic.partition": "true",
    "hive.exec.dynamic.partition.mode": "nonstrict",
    "spark.sql.parquet.writeLegacyFormat": "true",   # Impala-readable decimals
    "spark.yarn.executor.memoryOverhead": "1536",
    "spark.sql.shuffle.partitions": "200",
}


def get_spark(app_name, extra_conf=None):
    conf = SparkConf().setAppName(app_name)
    for key, value in dict(SPARK_DEFAULTS, **(extra_conf or {})).items():
        conf.set(key, value)
    return SparkSession.builder.config(conf=conf).enableHiveSupport().getOrCreate()


def legacy_contexts(app_name):
    """(SparkContext, HiveContext) for code paths not yet moved to SparkSession."""
    from pyspark import SparkContext
    from pyspark.sql import HiveContext

    sc = SparkContext.getOrCreate(SparkConf().setAppName(app_name))
    return sc, HiveContext(sc)


def parse_delimited(line, sep, width):
    """Split a text line; pad short rows, reject long ones (returns None)."""
    parts = line.rstrip("\r\n").split(sep)
    if len(parts) > width:
        return None
    return tuple(parts + [None] * (width - len(parts)))


def mask_email(email):
    if not email or "@" not in email:
        return None
    user, domain = email.split("@", 1)
    return (user[:1] + "***@" + domain).lower()


def normalise_phone(phone):
    digits = re.sub(r"\D+", "", phone or "")
    return "+" + digits if len(digits) >= 7 else None


mask_email_udf = F.udf(mask_email, StringType())
normalise_phone_udf = F.udf(normalise_phone, StringType())


def register_udfs(spark):
    spark.udf.register("mm_mask_email", mask_email, StringType())


def row_hash(cols):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256)


def dedupe_latest(df, keys, order_col):
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
