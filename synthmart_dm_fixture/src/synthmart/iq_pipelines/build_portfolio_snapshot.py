import os, time
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql import Window

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import get_most_recent_business_date, period_from_date, date_minus_days
from synthmart.iq_pipelines.schema_constants import (
    MART_CUSTOMER_SUMMARY,
    MART_PORTFOLIO_SNAPSHOT,
    MART_RM_BOOK,
)


# Portfolio snapshot = one row per RM per region, plus an 'ALL' region total per RM
# and an 'ALL' RM total per region (GROUPING SETS). The IQ landing page reads it.

# Creating variables
ALL_KEY = "ALL"
MIN_CUSTOMERS = 1
# REGIONS_EXCLUDED = ["TEST", "ZZ"]     # test branches were removed from the dim in May


def load_inputs(spark, business_date):
    # customer summary already has the RM and the balances for the business date
    summ = spark.sql(f"""
        SELECT s.cust_id, s.a_user_id, s.total_bal, s.total_rev_12m, d.region_cd
        FROM SYNTH_MART.mart_customer_summary s
        JOIN SYNTH_CORE.core_customer_dim d ON s.cust_id = d.cust_id
        WHERE s.business_date = '{business_date}'
          AND s.a_user_id IS NOT NULL
    """)
    return summ


def book_revenue(spark, business_date):
    # rm book has revenue split by role, only the primary share goes on the snapshot
    rb = (
        spark.table(MART_RM_BOOK)
        .where((F.col("business_date") == business_date) & (F.col("rm_role_cd") == "PRI"))
        .groupBy("a_user_id", "cust_id")
        .agg(F.sum("book_rev").alias("book_rev"))
    )
    return rb


def build_snapshot(spark, inputs, business_date):
    inputs.createOrReplaceTempView("v_ps_inputs")
    snap = spark.sql(f"""
        SELECT coalesce(a_user_id, '{ALL_KEY}') AS a_user_id,
               coalesce(region_cd, '{ALL_KEY}') AS region_cd,
               count(DISTINCT cust_id) AS cust_cnt,
               CAST(sum(total_bal) AS DECIMAL(20,2)) AS total_bal,
               CAST(sum(total_rev_12m) AS DECIMAL(20,2)) AS total_rev,
               grouping_id() AS gid
        FROM v_ps_inputs
        GROUP BY a_user_id, region_cd
        GROUPING SETS ((a_user_id, region_cd), (a_user_id), (region_cd))
    """)
    snap = snap.where(F.col("cust_cnt") >= MIN_CUSTOMERS).withColumn("business_date", F.lit(business_date))
    return snap


def rank_within_region(snap):
    # rank RMs inside each region by balance, printed for the regional managers
    w = Window.partitionBy("region_cd").orderBy(F.col("total_bal").desc())
    ranked = (
        snap.where((F.col("gid") == 0))
        .withColumn("bal_rank", F.rank().over(w))
        .withColumn("bal_share", F.col("total_bal") / F.sum("total_bal").over(Window.partitionBy("region_cd")))
    )
    return ranked


def check_totals(snap, inputs):
    # the ALL/ALL row doesn't exist (no grand total grouping set) so compare region totals instead
    region_tot = snap.where(F.col("a_user_id") == ALL_KEY).agg(F.sum("total_bal").alias("t")).first()["t"]
    input_tot = inputs.agg(F.sum("total_bal").alias("t")).first()["t"]
    print("region total", region_tot, "input total", input_tot)
    if region_tot is not None and input_tot is not None:
        diff = abs(float(region_tot) - float(input_tot))
        assert diff < 1.0, "portfolio totals do not tie out: %s" % diff
    return region_tot


def compare_prior(spark, snap, business_date):
    prior = date_minus_days(business_date, 7)
    prev = spark.sql(f"""
        SELECT a_user_id, region_cd, cust_cnt AS prev_cnt, total_bal AS prev_bal
        FROM SYNTH_MART.mart_portfolio_snapshot
        WHERE business_date = (
            SELECT max(business_date) FROM SYNTH_MART.mart_portfolio_snapshot WHERE business_date <= '{prior}'
        )
    """)
    j = (
        snap.join(prev, ["a_user_id", "region_cd"], "left")
        .withColumn("cnt_chg", F.col("cust_cnt") - F.coalesce("prev_cnt", F.lit(0)))
        .where(F.abs(F.col("cnt_chg")) > 50)
    )
    n = j.count()
    print("rm/region rows with >50 customer change week over week:", n)
    if n:
        j.select("a_user_id", "region_cd", "prev_cnt", "cust_cnt").show(20, False)
    return n


def orphan_rms(inputs, rb):
    # RMs on the summary but not in the book (or the other way round)
    a = inputs.select("a_user_id").distinct()
    b = rb.select("a_user_id").distinct()
    only_summary = a.join(b, "a_user_id", "left_anti").count()
    only_book = b.join(a, "a_user_id", "left_anti").count()
    print("rms only on summary:", only_summary, "only on book:", only_book)
    return only_summary, only_book


def region_mix(snap):
    # share of customers per region, region-level (ALL rm) rows only
    reg = snap.where(F.col("a_user_id") == ALL_KEY)
    tot = reg.agg(F.sum("cust_cnt").alias("t")).first()["t"] or 1
    mix = reg.withColumn("cust_share", F.round(F.col("cust_cnt") / F.lit(tot), 4)) \
        .select("region_cd", "cust_cnt", "cust_share").orderBy(F.col("cust_cnt").desc())
    mix.show(30, False)
    return mix


def concentration(snap, top_n=10):
    """Share of total balance held by the top N RMs.

    Args:
        snap (DataFrame): Snapshot rows.
        top_n (int): Number of RMs to include.

    Returns:
        float: Share between 0 and 1.
    """
    per_rm = snap.where(F.col("region_cd") == ALL_KEY)
    tot = per_rm.agg(F.sum("total_bal").alias("t")).first()["t"]
    top = per_rm.orderBy(F.col("total_bal").desc()).limit(top_n).agg(F.sum("total_bal").alias("t")).first()["t"]
    if not tot:
        return 0.0
    share = float(top or 0) / float(tot)
    print("top %s rm balance share: %.3f" % (top_n, share))
    return share


def revenue_per_customer(snap, top_n=15):
    # revenue per customer by RM (RM-level rows), helps spot books full of dormant customers
    per_rm = snap.where((F.col("region_cd") == ALL_KEY) & (F.col("a_user_id") != ALL_KEY))
    rpc = (
        per_rm.withColumn("rev_per_cust", F.round(F.col("total_rev") / F.greatest(F.col("cust_cnt"), F.lit(1)), 2))
        .withColumn("bal_per_cust", F.round(F.col("total_bal") / F.greatest(F.col("cust_cnt"), F.lit(1)), 2))
    )
    print("lowest revenue per customer:")
    rpc.orderBy("rev_per_cust").select("a_user_id", "cust_cnt", "rev_per_cust", "bal_per_cust").show(top_n, False)
    print("highest revenue per customer:")
    rpc.orderBy(F.col("rev_per_cust").desc()).select("a_user_id", "cust_cnt", "rev_per_cust", "bal_per_cust") \
        .show(top_n, False)
    return rpc


def negative_totals(snap):
    # negative total balance at RM level = loans outweigh deposits; fine, but print them
    neg = snap.where(F.col("total_bal") < 0)
    n = neg.count()
    if n:
        print("snapshot rows with negative total balance:", n)
        neg.orderBy("total_bal").show(10, False)
    return n


def segment_split(spark, business_date):
    """Commercial vs consumer balance per RM, printed for the sales leads.

    Args:
        spark (SparkSession): Active session.
        business_date (str): yyyy-mm-dd.

    Returns:
        DataFrame: a_user_id, comm_bal, cons_bal, comm_share.
    """
    summ = spark.table(MART_CUSTOMER_SUMMARY).where(
        (F.col("business_date") == business_date) & F.col("a_user_id").isNotNull())
    split = (
        summ.groupBy("a_user_id")
        .agg(F.sum(F.when(F.col("segment_cd") == "COMM", F.col("total_bal")).otherwise(0)).alias("comm_bal"),
             F.sum(F.when(F.col("segment_cd") == "CONS", F.col("total_bal")).otherwise(0)).alias("cons_bal"))
        .withColumn("comm_share",
                    F.round(F.col("comm_bal") / F.greatest(F.col("comm_bal") + F.col("cons_bal"), F.lit(1)), 3))
    )
    # RMs that are mostly consumer but sit in the commercial org (and vice versa) get flagged by HR
    split.where((F.col("comm_share") > 0.2) & (F.col("comm_share") < 0.8)).orderBy("a_user_id").show(20, False)
    return split


def rm_without_region(snap):
    # region ALL rows only come from the (a_user_id) grouping set; an RM with no region row is odd
    with_region = snap.where((F.col("region_cd") != ALL_KEY) & (F.col("a_user_id") != ALL_KEY)) \
        .select("a_user_id").distinct()
    totals = snap.where((F.col("region_cd") == ALL_KEY) & (F.col("a_user_id") != ALL_KEY)) \
        .select("a_user_id").distinct()
    odd = totals.join(with_region, "a_user_id", "left_anti")
    n = odd.count()
    print("rms with a total row but no region rows:", n)
    return n


def cust_count_bands(snap):
    # number of RMs by book size band (RM-level total rows)
    per_rm = snap.where(F.col("region_cd") == ALL_KEY)
    bands = per_rm.withColumn(
        "book_band",
        F.when(F.col("cust_cnt") >= 500, "500+")
        .when(F.col("cust_cnt") >= 250, "250-499")
        .when(F.col("cust_cnt") >= 100, "100-249")
        .when(F.col("cust_cnt") >= 25, "25-99")
        .otherwise("<25"),
    )
    bands.groupBy("book_band").count().orderBy("book_band").show()
    return bands


# ---------------------------------------------------------------------------
# first version built the snapshot with three separate group-bys and a union;
# replaced with GROUPING SETS (same numbers, one scan)
# ---------------------------------------------------------------------------
# def build_snapshot_v1(inputs, business_date):
#     a = inputs.groupBy("a_user_id", "region_cd").agg(F.countDistinct("cust_id").alias("cust_cnt"),
#                                                      F.sum("total_bal").alias("total_bal"),
#                                                      F.sum("total_rev_12m").alias("total_rev"))
#     b = inputs.groupBy("a_user_id").agg(F.countDistinct("cust_id").alias("cust_cnt"),
#                                         F.sum("total_bal").alias("total_bal"),
#                                         F.sum("total_rev_12m").alias("total_rev")) \
#         .withColumn("region_cd", F.lit("ALL"))
#     c = inputs.groupBy("region_cd").agg(F.countDistinct("cust_id").alias("cust_cnt"),
#                                         F.sum("total_bal").alias("total_bal"),
#                                         F.sum("total_rev_12m").alias("total_rev")) \
#         .withColumn("a_user_id", F.lit("ALL"))
#     return a.unionByName(b).unionByName(c).withColumn("business_date", F.lit(business_date))


def main(spark, business_date=None):
    t0 = time.time()
    business_date = business_date or get_most_recent_business_date(spark)
    print("portfolio snapshot for", business_date, "period", period_from_date(business_date))

    inputs = load_inputs(spark, business_date).cache()
    print(inputs.count())

    rb = book_revenue(spark, business_date)
    orphan_rms(inputs, rb)

    snap = build_snapshot(spark, inputs, business_date)
    check_totals(snap, inputs)

    ranked = rank_within_region(snap)
    ranked.where("bal_rank <= 3").orderBy("region_cd", "bal_rank").show(30, False)

    region_mix(snap)
    concentration(snap)
    rm_without_region(snap)
    cust_count_bands(snap)
    revenue_per_customer(snap)
    negative_totals(snap)
    segment_split(spark, business_date)
    compare_prior(spark, snap, business_date)

    out = snap.drop("gid").coalesce(8)
    write_hive_table_from_schema(spark, out, MART_PORTFOLIO_SNAPSHOT, mode="overwrite")
    invalidate_impala(MART_PORTFOLIO_SNAPSHOT)

    inputs.unpersist()
    print("portfolio snapshot done in %.1fs" % (time.time() - t0))

    # print(spark.table(MART_PORTFOLIO_SNAPSHOT).where(F.col("business_date") == business_date).count())


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=80, total_vcpu=6)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
