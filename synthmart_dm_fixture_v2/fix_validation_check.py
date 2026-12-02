#!/usr/bin/env python3
# fix_validation_check.py
#
# Validates the fix for the duplicate cust_id rows in SYNTH_MART.mart_customer_summary.
# Root cause: build_customer_summary joined the RM book on cust_id only, so customers with a
# PRI and a TM relationship came out twice. The fix keeps the primary RM (rm_role_cd = 'PRI').
# Run for a date before the fix (expect dups) and after (expect none). Also checks the IQ copy.
#
#   python3 fix_validation_check.py --before 2025-06-27 --after 2025-07-25
import os, sys
import argparse

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.data_engineering.utils import get_sql_server_properties, SQL_SERVER_DRIVER, MSSQL_JAR

try:
    import jaydebeapi
except ImportError:
    jaydebeapi = None

SUMMARY = "SYNTH_MART.mart_customer_summary"
RM_BOOK = "SYNTH_MART.mart_rm_book"
BEFORE = "2025-06-27"
AFTER = "2025-07-25"
# AFTER = "2025-07-18"   # first run with the fix, partial load


def dup_stats(spark, bd):
    df = spark.sql(f"""
        SELECT cust_id, COUNT(*) AS n, COUNT(DISTINCT a_user_id) AS n_rm
        FROM {SUMMARY}
        WHERE business_date = '{bd}'
        GROUP BY cust_id
        HAVING COUNT(*) > 1
    """)
    df = df.cache()
    n_dup = df.count()
    extra_rows = df.agg(F.sum(F.col("n") - 1).alias("x")).first()["x"] or 0
    return df, n_dup, extra_rows


def explain_dups(spark, bd, dups):
    # are the dup customers the ones with more than one RM on the book?
    dups.createOrReplaceTempView("v_summary_dups")
    res = spark.sql(f"""
        SELECT b.rm_role_cd, COUNT(DISTINCT d.cust_id) AS cust_cnt
        FROM v_summary_dups d
        JOIN {RM_BOOK} b ON b.cust_id = d.cust_id AND b.business_date = '{bd}'
        GROUP BY b.rm_role_cd
    """)
    res.show(20, False)
    return res


def totals_unchanged(spark, before, after):
    # balance total per segment should only move with the business, not by 2x for dup customers
    t = (spark.table(SUMMARY)
         .where(F.col("business_date").isin(before, after))
         .groupBy("business_date", "segment_cd")
         .agg(F.countDistinct("cust_id").alias("cust"),
              F.count("*").alias("rows"),
              F.sum("total_bal").alias("bal"),
              F.avg(F.col("attrition_score").cast("float")).alias("avg_score")))
    t.orderBy("segment_cd", "business_date").show(50, False)
    return t


def primary_rm_check(spark, bd):
    # after the fix every summary row should carry the PRI relationship from the book
    s = spark.table(SUMMARY).where(F.col("business_date") == bd).select("cust_id", "a_user_id")
    b = (spark.table(RM_BOOK).where((F.col("business_date") == bd) & (F.col("rm_role_cd") == "PRI"))
         .select("cust_id", F.col("a_user_id").alias("pri_user_id")))
    j = s.join(b, "cust_id", "left")
    not_pri = j.where(F.col("pri_user_id").isNotNull() & (F.col("a_user_id") != F.col("pri_user_id"))).count()
    no_pri = j.where(F.col("pri_user_id").isNull()).count()
    print("   rows whose RM is not the primary: %s, customers without a PRI on the book: %s" % (not_pri, no_pri))
    return not_pri, no_pri


def iq_dups(bd, environment, home_path="/home/workbench"):
    # same check on dbo.IQ_CustomerSummary; prints only unless DRY_RUN=0
    stmt = ("SELECT COUNT(*) FROM (SELECT cust_id FROM dbo.IQ_CustomerSummary "
            "WHERE business_date = ? GROUP BY cust_id HAVING COUNT(*) > 1) x")
    if os.getenv("DRY_RUN", "1") != "0" or jaydebeapi is None:
        print("DRY_RUN:", stmt, [bd])
        return None
    url, props = get_sql_server_properties(environment, home_path)
    conn = jaydebeapi.connect(SQL_SERVER_DRIVER, url, [props["user"], props["password"]], MSSQL_JAR)
    try:
        cur = conn.cursor()
        cur.execute(stmt, [bd])
        n = cur.fetchone()[0]
        cur.close()
    finally:
        conn.close()
    return n


def main():
    ap = argparse.ArgumentParser(description="validate the mart_customer_summary duplicate fix")
    ap.add_argument("--before", default=BEFORE)
    ap.add_argument("--after", default=AFTER)
    ap.add_argument("--env", default=os.getenv("SQL_ENVIRONMENT", "dev"))
    args = ap.parse_args()

    spark = generate_spark_instance(total_memory=20, total_vcpu=2, app_name="fix_validation_check")
    ok = True
    for label, bd in [("before", args.before), ("after", args.after)]:
        dups, n_dup, extra = dup_stats(spark, bd)
        print("%-6s %s duplicate customers=%s extra rows=%s" % (label, bd, n_dup, extra))
        if n_dup:
            dups.orderBy(F.col("n").desc()).show(10, False)
            explain_dups(spark, bd, dups)
            print("   columns on dup frame:", dups.columns)
        if label == "after" and n_dup:
            ok = False
        dups.unpersist()

    not_pri, no_pri = primary_rm_check(spark, args.after)
    if not_pri:
        ok = False
    # no_pri is expected for unassigned customers (a_user_id NULL), only report it

    totals_unchanged(spark, args.before, args.after)
    n_iq = iq_dups(args.after, args.env)
    if n_iq:
        print("IQ copy still has %s duplicate customers - rerun run_customer_summary" % n_iq)
        ok = False
    print("FIX VALIDATED" if ok else "FIX NOT VALIDATED")
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
