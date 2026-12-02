import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
from pyspark.sql.types import StructType, StructField, StringType, FloatType
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema
from lakeio.get_config import get_config
from lakeio.vault import get_secret
from synthmart.data_engineering.utils import *


# Revenue attribution by product family -> SYNTH_MART.mart_revenue_attribution
# Finance applies an FTP adjustment per family that lives in the Oracle ledger.
# On dev (DRY_RUN) we use the hard-coded fallback below instead of reading Oracle.

# Creating variables
FTP_FALLBACK = [
    ("DDA", 1.05), ("SAV", 0.97), ("CD", 0.92),
    ("LOAN", 1.00), ("MORT", 0.88), ("CARD", 1.10),
]
FTP_TABLE = "LEDGER.FTP_FAMILY_ADJ"
LOOKBACK = 3   # months of revenue that go into the attribution

FTP_SCHEMA = StructType([
    StructField("product_family", StringType(), True),
    StructField("ftp_factor", FloatType(), True),
])


def ftp_factors(spark: SparkSession, environment: str) -> DF:
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: using FTP fallback factors")
        return spark.createDataFrame(FTP_FALLBACK, FTP_SCHEMA)
    cfg = get_config(environment)
    pwd = get_secret("svc_synth_ledger", cfg["vault_folder"], environment)
    url = "jdbc:oracle:thin:@//" + cfg["oracle_host"] + ":1521/LEDGERSVC"
    props = {"user": "svc_synth_ledger", "password": pwd, "driver": ORACLE_DRIVER}
    df = spark.read.jdbc(url, FTP_TABLE, properties=props)
    return df.select("product_family", F.col("ftp_factor").cast(FTP_SCHEMA["ftp_factor"].dataType))


def revenue_window(spark: SparkSession, period: str) -> DF:
    periods = month_end_list(period, LOOKBACK)
    in_list = ",".join("'" + p + "'" for p in periods)
    rev = spark.sql(
        "SELECT cust_id, product_family, sum(total_rev) AS rev_amt "
        "FROM SYNTH_CORE.core_revenue_monthly "
        "WHERE period IN (" + in_list + ") "
        "GROUP BY cust_id, product_family"
    )
    return rev


def attribute(rev: DF, ftp: DF) -> DF:
    w = Window.partitionBy("cust_id")
    out = (rev.join(ftp, "product_family", "left")
           .withColumn("rev_amt", F.col("rev_amt") * F.coalesce(F.col("ftp_factor"), F.lit(1.0)))
           .withColumn("cust_total", F.sum(F.greatest(F.col("rev_amt"), F.lit(0.0))).over(w))
           .withColumn("attribution_pct",
                       F.when(F.col("cust_total") > 0,
                              F.greatest(F.col("rev_amt"), F.lit(0.0)) / F.col("cust_total"))
                       .otherwise(F.lit(0.0)))
           .drop("ftp_factor", "cust_total"))
    return out


def zero_customers(out: DF) -> int:
    # every family at 0% -> customer only had fee reversals in the window
    per = out.groupBy("cust_id").agg(F.max("attribution_pct").alias("mx"))
    n = per.where(F.col("mx") == 0).count()
    print("customers with all-zero attribution:", n)
    return n


def check_pct_sums(out: DF, tol: float = 0.001) -> int:
    # attribution should add up to 1 per customer (or 0 when nothing is positive)
    sums = out.groupBy("cust_id").agg(F.sum("attribution_pct").alias("s"))
    bad = sums.where((F.abs(F.col("s") - 1.0) > tol) & (F.col("s") > tol)).count()
    if bad:
        print("WARNING: %s customers where attribution does not sum to 1" % bad)
    return bad


def family_mix(out: DF) -> None:
    # revenue share by family across the book, finance compares this with the GL
    tot = out.agg(F.sum("rev_amt").alias("t")).first()["t"] or 1.0
    (out.groupBy("product_family")
     .agg(F.sum("rev_amt").alias("rev"), F.countDistinct("cust_id").alias("cust"))
     .withColumn("share", F.round(F.col("rev") / F.lit(float(tot)), 4))
     .orderBy(F.col("rev").desc())
     .show(20, False))


# def equal_split(rev):
#     # first version: equal split over held families, finance did not like it
#     w = Window.partitionBy("cust_id")
#     return rev.withColumn("attribution_pct", F.lit(1.0) / F.count("*").over(w))


def main(spark: SparkSession, period: str = None):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    period = period or period_from_date(get_most_recent_business_date(spark))

    ftp = ftp_factors(spark, environment)
    rev = revenue_window(spark, period)
    out = attribute(rev, ftp).withColumn("period", F.lit(period))

    # Grabbing one row to check if any values exist
    assert out.take(1), "no revenue rows for " + period
    print(out.count())

    # customers where everything is negative revenue (fee reversals) end up all zero
    zero_customers(out)
    check_pct_sums(out)
    family_mix(out)

    write_hive_table_from_schema(spark, out, "SYNTH_MART.mart_revenue_attribution", mode="overwrite")
    return out


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
