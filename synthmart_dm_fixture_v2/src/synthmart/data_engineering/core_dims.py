import os, sys
import datetime

from pyspark.sql import DataFrame as DF, SparkSession, Window
import pyspark.sql.functions as F
from pyspark.sql.functions import broadcast

from sparkprofile import generate_spark_instance
from lakeio.io import invalidate_impala, write_hive_table_from_schema
from synthmart.data_engineering.utils import get_most_recent_business_date, timed


CORE = "SYNTH_CORE"
STAGE = "SYNTH_STAGE"

# Creating variables
DEFAULT_LOAD_DATE = "2025-07-27"
MAX_HH_SIZE = 12          # anything bigger is a data problem (shared PO boxes etc)
INACTIVE_STATUS = ["C", "O"]

DIM_KEYS = {
    "core_customer_dim": ["cust_id"],
    "core_account_dim": ["acct_id"],
    "core_household": ["household_id", "cust_id"],
    "core_branch_dim": ["branch_id"],
}


def build_branch_dim(spark):
    # branch reference is small (few hundred rows) and static
    br = spark.sql("""
        SELECT branch_id,
               initcap(trim(branch_nm)) AS branch_nm,
               upper(coalesce(region_cd, 'UNK')) AS region_cd,
               upper(coalesce(market_cd, 'UNK')) AS market_cd
        FROM SYNTH_RAW.raw_branch_ref
        WHERE branch_id IS NOT NULL
    """).dropDuplicates(["branch_id"])
    br.write.mode("overwrite").saveAsTable(CORE + ".core_branch_dim")
    return br


def build_household(spark, load_date):
    cust = spark.table(STAGE + ".stg_customer").where(F.col("load_date") == load_date)

    # household = same last name token + same zip5 (simple rule agreed with the CRM team)
    hh = (
        cust.withColumn("last_tok", F.upper(F.element_at(F.split(F.col("full_nm"), " "), -1)))
        .withColumn("household_id", F.substring(F.sha2(F.concat_ws("|", "last_tok", "zip5"), 256), 1, 16))
    )
    w_size = Window.partitionBy("household_id")
    w_role = Window.partitionBy("household_id").orderBy(F.col("tenure_months").desc_nulls_last(), "cust_id")
    hh = (
        hh.withColumn("hh_size", F.count("cust_id").over(w_size))
        .withColumn("hh_rank", F.row_number().over(w_role))
        .withColumn("hh_role_cd", F.when(F.col("hh_rank") == 1, "HEAD")
                    .when(F.col("hh_rank") == 2, "SPOUSE").otherwise("MEMBER"))
    )
    # oversized households get split back into singletons
    hh = (
        hh.withColumn("household_id", F.when(F.col("hh_size") > MAX_HH_SIZE, F.concat(F.lit("S"), F.col("cust_id")))
                      .otherwise(F.col("household_id")))
        .withColumn("hh_role_cd", F.when(F.col("hh_size") > MAX_HH_SIZE, "HEAD").otherwise(F.col("hh_role_cd")))
        .withColumn("hh_size", F.when(F.col("hh_size") > MAX_HH_SIZE, 1).otherwise(F.col("hh_size")).cast("tinyint"))
        .select("household_id", "cust_id", "hh_role_cd", "hh_size")
    )
    write_hive_table_from_schema(spark, hh, "SYNTH_CORE.core_household", mode="overwrite")
    return hh


def build_customer_dim(spark, load_date, branch_df, hh_df):
    cust = spark.table("SYNTH_STAGE.stg_customer").where(F.col("load_date") == load_date)
    dim = (
        cust.join(broadcast(branch_df.select("branch_id", "region_cd")), "branch_id", "left")
        .join(hh_df.select("cust_id", "household_id"), "cust_id", "left")
        .withColumn("region_cd", F.coalesce("region_cd", F.lit("UNK")))
        .withColumn("is_active", F.when(F.col("status_cd").isin(INACTIVE_STATUS), 0).otherwise(1).cast("tinyint"))
        .select("cust_id", "full_nm", "segment_cd", "branch_id", "region_cd", "age_yrs",
                "tenure_months", "household_id", "is_active")
    )
    dim.createOrReplaceTempView("v_customer_dim_new")

    # keep customers that dropped off the feed but mark them inactive (soft delete)
    merged = spark.sql(f"""
        SELECT n.* FROM v_customer_dim_new n
        UNION ALL
        SELECT o.cust_id, o.full_nm, o.segment_cd, o.branch_id, o.region_cd, o.age_yrs,
               o.tenure_months, o.household_id, CAST(0 AS TINYINT) AS is_active
        FROM {CORE}.core_customer_dim o
        LEFT ANTI JOIN v_customer_dim_new n ON o.cust_id = n.cust_id
    """).cache()
    print(merged.count())

    # overwrite of a table being read in the same plan fails -> break lineage with a checkpoint first
    # merged.write.mode("overwrite").saveAsTable(CORE + ".core_customer_dim_tmp")
    snap = merged.localCheckpoint(eager=True)
    snap.write.insertInto(CORE + ".core_customer_dim", overwrite=True)
    merged.unpersist()
    return dim


def build_account_dim(spark, load_date):
    acct = spark.sql(f"""
        SELECT s.acct_id, s.cust_id, s.product_cd, s.product_family,
               coalesce(p.line_of_business, 'UNASSIGNED') AS line_of_business,
               s.open_dt, s.close_dt, s.is_open
        FROM {STAGE}.stg_account s
        LEFT JOIN SYNTH_RAW.raw_product_ref p ON s.product_cd = p.product_cd
        WHERE s.load_date = '{load_date}'
    """)
    # print(acct.groupBy("line_of_business").count().show())
    acct.write.mode("overwrite").format("parquet").saveAsTable("SYNTH_CORE.core_account_dim")
    return acct


def duplicate_key_report(spark, frames):
    # Grabbing dup counts per dim so they show in the log
    report = []
    for name, frame in frames.items():
        keys = [k for k in DIM_KEYS[name] if k in frame.columns]
        dups = frame.groupBy(*keys).count().where("count > 1").limit(5)
        rows = dups.collect()
        report.append((name, len(rows)))
        if rows:
            print("dup keys in", name, rows[:3])
    return report


def null_rate_profile(df, cols=None, threshold=0.25):
    """Computes the share of nulls per column and flags the ones above threshold.

    Args:
        df (DataFrame): Dimension to profile.
        cols (list): Columns to check; all columns when None.
        threshold (float): Null share that triggers a warning.

    Returns:
        dict: column -> null share.
    """
    cols = cols or df.columns
    total = df.count()
    if total == 0:
        print("empty dim, skipping null profile")
        return {}
    aggs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]
    row = df.agg(*aggs).first()
    shares = {}
    for c in cols:
        shares[c] = float(row[c] or 0) / total
        if shares[c] > threshold:
            print("WARNING: %s null share %.2f above %.2f" % (c, shares[c], threshold))
    return shares


def segment_change_counts(spark, load_date):
    # how many customers moved segment since the previous load (for the weekly ops mail)
    prev = spark.sql(f"""
        SELECT max(load_date) AS d FROM {STAGE}.stg_customer WHERE load_date < '{load_date}'
    """).first()["d"]
    if prev is None:
        print("no previous load, skipping segment change counts")
        return None

    cur_df = spark.table(STAGE + ".stg_customer").where(F.col("load_date") == load_date) \
        .select("cust_id", F.col("segment_cd").alias("seg_new"))
    prev_df = spark.table(STAGE + ".stg_customer").where(F.col("load_date") == prev) \
        .select("cust_id", F.col("segment_cd").alias("seg_old"))

    moves = (
        cur_df.join(prev_df, "cust_id", "inner")
        .where(F.col("seg_new") != F.col("seg_old"))
        .groupBy("seg_old", "seg_new").count()
        .orderBy(F.col("count").desc())
    )
    moves.show(20, False)
    return moves


def region_rollup_check(cust_dim, branch_dim):
    # every region on the customer dim should exist on the branch dim
    cust_regions = cust_dim.select("region_cd").distinct()
    br_regions = branch_dim.select("region_cd").distinct()
    orphans = cust_regions.join(br_regions, "region_cd", "left_anti").where(F.col("region_cd") != "UNK")
    n = orphans.count()
    if n > 0:
        print("orphan regions on customer dim:", n)
        orphans.show(10, False)
    return n


def age_tenure_sanity(cust_dim, max_age=110, max_tenure=1200):
    # impossible ages / tenures come from bad source dates, the stage load nulls most of them
    bad_age = cust_dim.where((F.col("age_yrs") < 0) | (F.col("age_yrs") > max_age)).count()
    bad_ten = cust_dim.where((F.col("tenure_months") < 0) | (F.col("tenure_months") > max_tenure)).count()
    print("bad ages:", bad_age, "bad tenures:", bad_ten)
    return bad_age, bad_ten


def line_of_business_mix(acct_dim):
    # open accounts by line of business; UNASSIGNED means a product missing from the reference data
    mix = (
        acct_dim.where(F.col("is_open") == 1)
        .groupBy("line_of_business").agg(F.count("acct_id").alias("open_accts"))
        .orderBy(F.col("open_accts").desc())
    )
    mix.show(20, False)
    return mix


def household_size_hist(hh):
    # quick distribution, sizes over 6 are rare
    hist = (
        hh.groupBy("hh_size").agg(F.countDistinct("household_id").alias("hh_cnt"))
        .orderBy("hh_size")
    )
    hist.show(15, False)
    return hist


@timed
def main(spark, load_date=None):
    load_date = load_date or DEFAULT_LOAD_DATE
    bd = get_most_recent_business_date(spark, load_date)
    print("Running core dims for", load_date, "(business date", bd, ")")

    branch = build_branch_dim(spark)
    hh = build_household(spark, load_date)
    cust = build_customer_dim(spark, load_date, branch, hh)
    acct = build_account_dim(spark, load_date)

    rep = duplicate_key_report(spark, {
        "core_customer_dim": cust,
        "core_account_dim": acct,
        "core_household": hh,
        "core_branch_dim": branch,
    })
    print(rep)

    # data quality prints, nothing fails on these yet
    null_rate_profile(cust, ["segment_cd", "region_cd", "age_yrs", "household_id"])
    null_rate_profile(acct, threshold=0.4)
    region_rollup_check(cust, branch)
    household_size_hist(hh)
    age_tenure_sanity(cust)
    line_of_business_mix(acct)
    segment_change_counts(spark, load_date)

    for t in DIM_KEYS:
        invalidate_impala(CORE + "." + t)

    # old hard-coded run, Feb close
    # main(spark, "2025-02-28")


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
