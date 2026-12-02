"""Builds SYNTH_MART.mart_rm_book: one row per RM, customer and role with credited balance/revenue.

Crediting rules (agreed with sales finance, 2025 plan year):
    PRI  - 100% of balance and revenue
    TM   - 50% shadow credit on balance, 25% on revenue
    SPEC - 0% balance, 25% revenue (product specialists)
    other roles are carried with zero credit so the book still lists the customer.
"""
import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    period_from_date,
    month_end_list,
    timed,
)
from synthmart.iq_pipelines.schema_constants import MART_RM_BOOK, DEFAULT_RUN_DATE


# Creating variables
BAL_CREDIT = {"PRI": 1.0, "TM": 0.5, "SPEC": 0.0}
REV_CREDIT = {"PRI": 1.0, "TM": 0.25, "SPEC": 0.25}
REV_MONTHS = 12
STAGE_DB = "SYNTH_STAGE"
CORE_DB = "SYNTH_CORE"


def credit_frame(spark):
    rows = []
    for role in sorted(set(BAL_CREDIT) | set(REV_CREDIT)):
        rows.append((role, float(BAL_CREDIT.get(role, 0.0)), float(REV_CREDIT.get(role, 0.0))))
    return spark.createDataFrame(rows, ["rm_role_cd", "bal_credit", "rev_credit"])


def rm_assignments(spark, period):
    rm = spark.table(STAGE_DB + ".stg_rm_portfolio").where(F.col("snapshot_month") == period)

    # one row per rm/customer/role; the CRM sends repeats when an assignment is edited
    w = Window.partitionBy("a_user_id", "cust_id", "rm_role_cd").orderBy(F.col("is_primary").desc())
    rm = rm.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")

    # a customer can only have one PRI on the book; extra PRIs are demoted to TM
    w2 = Window.partitionBy("cust_id").orderBy(F.col("is_primary").desc(), "a_user_id")
    rm = (
        rm.withColumn("pri_rank", F.when(F.col("rm_role_cd") == "PRI", F.dense_rank().over(w2)))
        .withColumn("rm_role_cd", F.when((F.col("rm_role_cd") == "PRI") & (F.col("pri_rank") > 1), "TM")
                    .otherwise(F.col("rm_role_cd")))
        .drop("pri_rank")
    )
    return rm


def customer_balances(spark, business_date):
    return spark.sql(f"""
        SELECT cust_id, sum(ledger_bal) AS cust_bal
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date = '{business_date}'
        GROUP BY cust_id
    """)


def customer_revenue(spark, period):
    periods = month_end_list(period, REV_MONTHS)
    rev = (
        spark.table(CORE_DB + ".core_revenue_monthly")
        .where(F.col("period").isin(periods))
        .groupBy("cust_id")
        .agg(F.sum("total_rev").alias("cust_rev"))
    )
    return rev


def build_book(spark, business_date):
    period = period_from_date(business_date)
    rm = rm_assignments(spark, period)
    bal = customer_balances(spark, business_date)
    rev = customer_revenue(spark, period)
    cr = credit_frame(spark)

    book = (
        rm.join(bal, "cust_id", "left")
        .join(rev, "cust_id", "left")
        .join(F.broadcast(cr), "rm_role_cd", "left")
        .fillna(0.0, ["cust_bal", "cust_rev", "bal_credit", "rev_credit"])
        .withColumn("book_bal", F.round(F.col("cust_bal") * F.col("bal_credit"), 2))
        .withColumn("book_rev", F.round(F.col("cust_rev") * F.col("rev_credit"), 2))
        .withColumn("business_date", F.lit(business_date))
        .select("a_user_id", "cust_id", "rm_role_cd", "book_bal", "book_rev", "business_date")
    )
    return book


def check_book(book):
    # Grabbing one row to check if any values exist
    assert book.take(1), "rm book empty"

    # PRI balance must equal customer balance (sum over customers with a PRI)
    pri = book.where(F.col("rm_role_cd") == "PRI")
    dup_pri = pri.groupBy("cust_id").count().where("count > 1").count()
    assert dup_pri == 0, "customers with more than one PRI: %s" % dup_pri

    stats = book.groupBy("rm_role_cd").agg(
        F.count("*").alias("rows"),
        F.sum("book_bal").alias("bal"),
        F.sum("book_rev").alias("rev"),
    ).orderBy("rm_role_cd")
    stats.show(20, False)
    return stats


def book_size_bands(book):
    # band RMs by number of primary customers, for the capacity report
    sizes = book.where(F.col("rm_role_cd") == "PRI").groupBy("a_user_id").agg(F.count("cust_id").alias("n"))
    banded = sizes.withColumn(
        "size_band",
        F.when(F.col("n") >= 400, "XL").when(F.col("n") >= 200, "L").when(F.col("n") >= 75, "M").otherwise("S"),
    )
    banded.groupBy("size_band").count().orderBy("size_band").show()
    return banded


def customers_without_pri(spark, book, business_date):
    # customers with a balance but no PRI anywhere on the book
    bal = customer_balances(spark, business_date).where(F.col("cust_bal") > 0)
    pri = book.where(F.col("rm_role_cd") == "PRI").select("cust_id").distinct()
    orphans = bal.join(pri, "cust_id", "left_anti")
    n = orphans.count()
    print("customers with balance but no PRI:", n)
    return n


def week_over_week(spark, book, business_date):
    prev = spark.sql(f"""
        SELECT a_user_id, sum(book_bal) AS prev_bal
        FROM SYNTH_MART.mart_rm_book
        WHERE business_date = date_sub('{business_date}', 7)
        GROUP BY a_user_id
    """)
    cur = book.groupBy("a_user_id").agg(F.sum("book_bal").alias("cur_bal"))
    j = cur.join(prev, "a_user_id", "left").withColumn("chg", F.col("cur_bal") - F.coalesce("prev_bal", F.lit(0)))
    j.orderBy(F.abs(F.col("chg")).desc()).show(15, False)
    return j


def credit_totals_tie_out(spark, book, business_date):
    """PRI-credited balance should equal the balance of customers that have a PRI.

    Args:
        spark (SparkSession): Active session.
        book (DataFrame): Book rows for the date.
        business_date (str): yyyy-mm-dd.

    Returns:
        float: Absolute difference.
    """
    pri_custs = book.where(F.col("rm_role_cd") == "PRI").select("cust_id").distinct()
    bal = customer_balances(spark, business_date).join(pri_custs, "cust_id", "inner")
    expected = bal.agg(F.sum("cust_bal").alias("t")).first()["t"] or 0
    credited = book.where(F.col("rm_role_cd") == "PRI").agg(F.sum("book_bal").alias("t")).first()["t"] or 0
    diff = abs(float(expected) - float(credited))
    print("PRI credited balance", credited, "expected", expected, "diff", round(diff, 2))
    if diff > 1.0:
        print("WARNING: PRI credit does not tie out")
    return diff


def revenue_without_balance(book):
    # customers with credited revenue but no balance are usually fee-only (treasury services)
    odd = book.where((F.col("book_rev") > 0) & (F.col("book_bal") == 0) & (F.col("rm_role_cd") == "PRI"))
    n = odd.count()
    print("PRI rows with revenue but no balance:", n)
    return n


def book_overlap(book, top_n=10):
    # customers on many books (one PRI plus lots of TM/SPEC) inflate shadow credit
    per_cust = book.groupBy("cust_id").agg(F.countDistinct("a_user_id").alias("rm_cnt"))
    heavy = per_cust.where(F.col("rm_cnt") >= 4)
    n = heavy.count()
    print("customers on 4+ books:", n)
    if n:
        heavy.orderBy(F.col("rm_cnt").desc()).show(top_n, False)
    return n


def role_code_check(book):
    # unknown role codes still get zero credit, but the CRM team wants to hear about them
    known = set(BAL_CREDIT) | set(REV_CREDIT)
    roles = [r[0] for r in book.select("rm_role_cd").distinct().take(50)]
    unknown = [r for r in roles if r not in known]
    if unknown:
        print("role codes with no crediting rule:", unknown)
    return unknown


def shadow_credit_ratio(book):
    # TM shadow balance vs PRI balance; finance expects roughly 0.1-0.3
    tot = book.groupBy().agg(
        F.sum(F.when(F.col("rm_role_cd") == "PRI", F.col("book_bal")).otherwise(0)).alias("pri"),
        F.sum(F.when(F.col("rm_role_cd") == "TM", F.col("book_bal")).otherwise(0)).alias("tm"),
    ).first()
    ratio = float(tot["tm"] or 0) / float(tot["pri"] or 1)
    print("TM shadow / PRI balance ratio: %.3f" % ratio)
    return ratio


# ---- before the crediting rules: everybody got 100% (double counted in the region totals) ----
# def build_book_v1(spark, business_date):
#     rm = spark.table("SYNTH_STAGE.stg_rm_portfolio")
#     bal = customer_balances(spark, business_date)
#     return rm.join(bal, "cust_id").withColumnRenamed("cust_bal", "book_bal") \
#         .withColumn("book_rev", F.lit(0.0)).withColumn("business_date", F.lit(business_date))


@timed
def main(spark, business_date=None):
    business_date = business_date or get_most_recent_business_date(spark) or DEFAULT_RUN_DATE
    print("rm book for", business_date)

    book = build_book(spark, business_date)
    check_book(book)
    book_size_bands(book)
    customers_without_pri(spark, book, business_date)
    role_code_check(book)
    shadow_credit_ratio(book)
    revenue_without_balance(book)
    book_overlap(book)
    credit_totals_tie_out(spark, book, business_date)
    week_over_week(spark, book, business_date)

    write_hive_table_from_schema(spark, book, MART_RM_BOOK, mode="overwrite")
    invalidate_impala(MART_RM_BOOK)

    # old: wrote to the table without the role column and the app summed it twice
    # book.groupBy("a_user_id", "cust_id").agg(F.sum("book_bal")).write.mode("append").saveAsTable(MART_RM_BOOK)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
