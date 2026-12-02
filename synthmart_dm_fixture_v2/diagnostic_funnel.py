#!/usr/bin/env python3
# diagnostic_funnel.py - row-count funnel RAW -> STAGE -> CORE -> FEATURES -> MART for one segment
#
# Where do the customers of a segment drop out? Prints customer counts at each layer and the
# customers lost between consecutive steps.
#   python3 diagnostic_funnel.py --segment SBB --run_date 2025-07-27
import os, sys, time
import argparse

from pyspark import SparkContext
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.data_engineering.utils import period_from_date, get_most_recent_business_date

# (step, table, partition column, which date to use)
FUNNEL = [
    ("RAW", "SYNTH_RAW.raw_customer_master", "load_date", "run"),
    ("STAGE", "SYNTH_STAGE.stg_customer", "load_date", "run"),
    ("CORE", "SYNTH_CORE.core_customer_dim", None, None),
    ("FEATURES", "SYNTH_FEATURES.ftr_customer_360", "period", "period"),
    ("MART", "SYNTH_MART.mart_customer_summary", "business_date", "bd"),
]
SEGMENT = "SBB"
RUN_DATE = "2025-07-27"
# SEGMENT = "RET"
# RUN_DATE = "2025-06-29"


def step_keys(spark, tbl, part_col, part_val, segment):
    where = f"segment_cd = '{segment}'"
    if part_col:
        where += f" AND {part_col} = '{part_val}'"
    return spark.sql(f"SELECT DISTINCT cust_id FROM {tbl} WHERE {where}")


def unsegmented(spark, tbl, part_col, part_val):
    # customers with no segment at all never make it into any segment funnel
    df = spark.table(tbl)
    if part_col:
        df = df.where(F.col(part_col) == part_val)
    return df.where(F.col("segment_cd").isNull() | (F.trim(F.col("segment_cd")) == "")).select("cust_id") \
        .distinct().count()


def segment_mix(spark, tbl, part_col, part_val, top=8):
    # what segments exist at this step (spot renamed codes, e.g. SBB -> SB)
    df = spark.table(tbl)
    if part_col:
        df = df.where(F.col(part_col) == part_val)
    return [(r["segment_cd"], r["n"]) for r in
            df.groupBy("segment_cd").agg(F.countDistinct("cust_id").alias("n"))
              .orderBy(F.col("n").desc()).take(top)]


def main():
    ap = argparse.ArgumentParser(description="customer funnel through the layers for one segment")
    ap.add_argument("--segment", default=SEGMENT)
    ap.add_argument("--run_date", default=RUN_DATE)
    ap.add_argument("--show_lost", type=int, default=10)
    ap.add_argument("--mix", action="store_true", help="print the segment mix at every step")
    args = ap.parse_args()
    t0 = time.time()

    spark = generate_spark_instance(total_memory=20, total_vcpu=4, app_name="diagnostic_funnel")
    sc = SparkContext.getOrCreate()
    period = period_from_date(args.run_date)
    bd = get_most_recent_business_date(spark, args.run_date)
    vals = {"run": args.run_date, "period": period, "bd": bd}
    print("segment", args.segment, "run_date", args.run_date, "period", period, "business_date", bd)

    results = []
    prev_keys, prev_step = None, None
    for step, tbl, pcol, kind in FUNNEL:
        keys = step_keys(spark, tbl, pcol, vals.get(kind), args.segment).cache()
        n = keys.count()
        lost = gained = None
        if prev_keys is not None:
            lost = prev_keys.join(keys, "cust_id", "left_anti").count()
            gained = keys.join(prev_keys, "cust_id", "left_anti").count()
            if lost and args.show_lost:
                print("   sample of customers lost %s -> %s:" % (prev_step, step))
                prev_keys.join(keys, "cust_id", "left_anti").show(args.show_lost, False)
            prev_keys.unpersist()
        results.append((step, tbl, n, lost, gained))
        print("%-9s %-40s customers=%-10s lost=%-8s gained=%s" % (step, tbl, n, lost, gained))
        if args.mix:
            print("   segment mix:", segment_mix(spark, tbl, pcol, vals.get(kind)))
            print("   no segment:", unsegmented(spark, tbl, pcol, vals.get(kind)))
        prev_keys, prev_step = keys, step
        # print("eeeee", step)
    if prev_keys is not None:
        prev_keys.unpersist()

    # segment can change between RAW and CORE (re-segmentation); count those for the RAW losers
    moved = spark.sql(f"""
        SELECT d.segment_cd, COUNT(*) AS n
        FROM {FUNNEL[2][1]} d
        JOIN (SELECT DISTINCT cust_id FROM {FUNNEL[0][1]}
              WHERE segment_cd = '{args.segment}' AND load_date = '{args.run_date}') r
          ON r.cust_id = d.cust_id
        GROUP BY d.segment_cd
    """)
    moved.show(20, False)

    # tiny summary frame so it can be shown with the same .show() formatting as the rest
    summary = spark.createDataFrame(sc.parallelize(
        [(s, t, int(n), lo if lo is None else int(lo)) for s, t, n, lo, g in results]),
        ["step", "table", "customers", "lost_from_prev"])
    summary.show(10, False)
    first = results[0][2] or 1
    print("RAW -> MART retention %.2f%%" % (100.0 * results[-1][2] / first))
    print("done %.1fs" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
