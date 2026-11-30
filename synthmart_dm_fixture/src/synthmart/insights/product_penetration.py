import os, copy, time
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema
from synthmart.data_engineering.utils import get_most_recent_business_date, period_from_date
from synthmart.iq_pipelines.schema_constants import MART_PRODUCT_PENETRATION


# product penetration = share of active customers in a region holding the family
FAMILIES = ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD"]
MIN_REGION_CUSTOMERS = 25     # tiny regions make the dashboard look silly


def regions(spark: SparkSession) -> DF:
    return (spark.table("SYNTH_CORE.core_customer_dim")
            .where(F.col("is_active") == 1)
            .select("cust_id", F.coalesce("region_cd", F.lit("UNK")).alias("region_cd")))


def region_sizes(cust: DF) -> None:
    # regions under MIN_REGION_CUSTOMERS are dropped, print them so nobody is surprised
    small = (cust.groupBy("region_cd").agg(F.countDistinct("cust_id").alias("n"))
             .where(F.col("n") < MIN_REGION_CUSTOMERS))
    print("regions below the minimum:", small.count())
    small.show(20, False)


# region codes merged in the 2024 re-org (the customer dim already has the new codes)
# REGION_MERGES = {"R11": "R03", "R12": "R03", "R14": "R07"}


def range_check(out: DF) -> int:
    # share must be in 0..1, anything else means the holdings and the customer dim disagree
    bad = out.where((F.col("penetration_pct") < 0) | (F.col("penetration_pct") > 1)).count()
    if bad:
        print("WARNING: penetration out of range rows:", bad)
    return bad


def family_coverage(out: DF) -> list:
    # families that did not show up in any region (new product, or a code change upstream)
    found = set(r["product_family"] for r in out.select("product_family").distinct().take(50))
    missing = [f for f in FAMILIES if f not in found]
    if missing:
        print("families with no holders:", missing)
    return missing


def top_regions(out: DF, family: str = "CARD", n: int = 10) -> None:
    (out.where(F.col("product_family") == family)
     .orderBy(F.col("penetration_pct").desc())
     .select("region_cd", "penetration_pct", "cust_cnt")
     .show(n, False))


# def penetration_by_branch(spark, period):
#     # branch level was too noisy, region is what the dashboard shows
#     return spark.sql("select branch_id, product_family, count(*) from ... group by 1, 2")


def main(spark: SparkSession, period: str = None):
    period = period or period_from_date(get_most_recent_business_date(spark))

    held = spark.sql(
        "SELECT cust_id, product_family FROM SYNTH_CORE.core_product_holdings "
        "WHERE period = '{p}' AND holding_flag = 1".format(p=period)
    )
    cust = regions(spark)

    region_sizes(cust)

    denom = cust.groupBy("region_cd").agg(F.countDistinct("cust_id").alias("region_cust"))
    numer = (held.join(cust, "cust_id", "inner")
             .where(F.col("product_family").isin(FAMILIES))
             .groupBy("region_cd", "product_family")
             .agg(F.countDistinct("cust_id").alias("cust_cnt")))

    out = (numer.join(denom, "region_cd", "inner")
           .where(F.col("region_cust") >= MIN_REGION_CUSTOMERS)
           .withColumn("penetration_pct", (F.col("cust_cnt") / F.col("region_cust")).cast("float"))
           .withColumn("cust_cnt", F.col("cust_cnt").cast("int"))
           .withColumn("period", F.lit(period))
           .drop("region_cust"))

    # Grabbing one row to check if any values exist
    assert len(out.take(1)) > 0, "no penetration rows"
    print("eeeee", out.count())
    range_check(out)
    family_coverage(out)
    # top_regions(out, "MORT")

    # out.orderBy("region_cd", "product_family").show(100, False)
    write_hive_table_from_schema(spark, out, MART_PRODUCT_PENETRATION, mode="overwrite")
    return out


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=40, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
