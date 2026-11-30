import os, copy, time
import sys
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import *
from synthmart.iq_pipelines.schema_constants import *


# Insights feed -> IQ_InsightsFeed
#
# The mart has many insight rows per customer. IQ wants ONE row per customer with:
#   - insight count, the top insight (lowest priority number = most important)
#   - one count column per insight type (pivot) for the filter chips on the screen
# Insights older than MAX_AGE_DAYS are dropped; the feed is cumulative upstream.

# Creating variables
INSIGHT_TYPES = ["BALANCE", "CREDIT", "DIGITAL", "PRODUCT", "SERVICE"]
MAX_AGE_DAYS = 30
MAX_TXT_LEN = 400          # IQ column is nvarchar(400)

# old type list before DIGITAL was split out of SERVICE
# INSIGHT_TYPES = ["BALANCE", "CREDIT", "PRODUCT", "SERVICE"]


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


def unknown_types(df: DF) -> list:
    # insight types the pivot does not know about get dropped silently, so shout about them
    found = [r["insight_type"] for r in df.select("insight_type").distinct().take(100)]
    extra = [t for t in found if t not in INSIGHT_TYPES]
    if extra:
        print("WARNING: insight types not in pivot list:", extra)
    return extra


def recent_insights(spark: SparkSession, business_date: str) -> DF:
    floor = date_minus_days(business_date, MAX_AGE_DAYS)
    df = (
        spark.table(MART_INSIGHTS_FEED)
        .where(F.col("business_date") == business_date)
        .where(F.col("created_dt") >= F.lit(floor))
        .withColumn("insight_type", F.upper(F.trim("insight_type")))
        .withColumn("insight_txt", F.substring(F.col("insight_txt"), 1, MAX_TXT_LEN))
        # same insight text re-issued every day -> keep the newest
        .dropDuplicates(["cust_id", "insight_type", "insight_txt"])
    )
    return df


def top_insight(df: DF) -> DF:
    w = Window.partitionBy("cust_id").orderBy(F.col("priority").asc(), F.col("created_dt").desc(), "insight_type")
    top = (
        df.withColumn("rn", F.row_number().over(w))
        .where("rn = 1")
        .select("cust_id", F.col("insight_type").alias("top_insight_type"),
                F.col("insight_txt").alias("top_insight_txt"))
    )
    return top


def type_pivot(df: DF) -> DF:
    piv = (
        df.groupBy("cust_id")
        .pivot("insight_type", INSIGHT_TYPES)
        .agg(F.count("insight_txt"))
        .fillna(0, INSIGHT_TYPES)
    )
    return piv


def priority_profile(df: DF) -> None:
    # spread of priorities per type; priority 1 should be rare
    (df.groupBy("insight_type")
     .agg(F.count("*").alias("n"), F.min("priority").alias("min_p"), F.max("priority").alias("max_p"),
          F.round(F.avg("priority"), 2).alias("avg_p"))
     .orderBy("insight_type")
     .show(20, False))


def long_texts(df: DF) -> int:
    # texts at the limit were probably cut mid-sentence
    n = df.where(F.length("insight_txt") >= MAX_TXT_LEN).count()
    if n:
        print("insight texts truncated to %s chars: %s" % (MAX_TXT_LEN, n))
    return n


def rm_load(out: DF, n: int = 10) -> None:
    # RMs with the most customers carrying a priority-1 insight (the app shows a red badge)
    (out.where(F.col("max_priority") == 1)
     .groupBy("CBM").agg(F.count("cust_id").alias("p1_customers"))
     .orderBy(F.col("p1_customers").desc())
     .show(n, False))


# def old_header(spark):
#     # took the RM from the customer summary instead of the insight row; stale for moved customers
#     return spark.sql("select cust_id, a_user_id from SYNTH_MART.mart_customer_summary")


def main(spark: SparkSession, business_date: str = None):
    home_path = HOME_PATH
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_INSIGHTS_FEED]

    business_date = business_date or get_most_recent_business_date(spark)
    print("insights business_date", business_date)

    ins = recent_insights(spark, business_date).cache()
    print(ins.count())
    unknown_types(ins)
    priority_profile(ins)
    long_texts(ins)

    ins.createOrReplaceTempView("v_insights_recent")

    # header stats per customer, RM comes from the newest insight row
    header = spark.sql("""
        SELECT cust_id,
               max(a_user_id) AS a_user_id,
               count(*) AS insight_cnt,
               min(priority) AS max_priority
        FROM v_insights_recent
        GROUP BY cust_id
    """)

    out = (
        header.join(top_insight(ins), "cust_id", "left")
        .join(type_pivot(ins), "cust_id", "left")
        .withColumnRenamed("a_user_id", "CBM")
        .withColumn("business_date", F.lit(business_date))
    )

    checking_dataframe_values(out, MART_INSIGHTS_FEED)

    # every customer in the header must have a top insight
    missing_top = out.where(F.col("top_insight_type").isNull()).count()
    print("customers without a top insight:", missing_top)
    assert missing_top == 0
    rm_load(out)

    # print("eeeee")
    # out.show(5, False)

    # counts by type for the run log
    print({t: out.agg(F.sum(t)).first()[0] for t in INSIGHT_TYPES})

    out = out.select(*IQ_INSIGHTS_COLS)
    write_data_to_db_env(out, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[business_date])
    ins.unpersist()


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=150, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
