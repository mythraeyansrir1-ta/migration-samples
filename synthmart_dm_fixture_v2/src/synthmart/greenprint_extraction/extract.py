import os, copy, time
import sys
import argparse
import datetime
from functools import reduce

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, write_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import *
from synthmart.iq_pipelines.schema_constants import (
    MART_ATTRITION_SCORES,
    MART_NBS_RECOMMENDATIONS,
    DATA_MART_NAME,
)
from synthmart.greenprint_extraction import section_mapping
from synthmart.greenprint_extraction.section_mapping import SECTION_METRICS, stack_expression


# Greenprint extract
# One long table: (cust_id, a_user_id, blueprint_section, metric_nm, metric_val) per business date.
# Metrics are collected wide (one column per metric, one row per customer) from the
# feature / mart tables, then unpivoted:
#   - RELATIONSHIP / WALLET / RISK / OPPORTUNITY with stack() in SQL
#   - SERVICE from a map column + explode (channel metrics come out of a pivot)

# Creating variables
data_mart_name = DATA_MART_NAME
FEATURES_DB = "SYNTH_FEATURES"
CORE_DB = "SYNTH_CORE"
STACK_SECTIONS = ["RELATIONSHIP", "WALLET", "RISK", "OPPORTUNITY"]
MAP_SECTIONS = ["SERVICE"]
DIGITAL_CHANNELS = ["MOB", "WEB", "APP"]
BRANCH_CHANNELS = ["BRANCH", "TELLER"]
REV_UPSIDE_FACTOR = 0.18     # finance rule of thumb: 18% upside on 12m revenue for under-banked customers
UNDERBANKED_PRODUCTS = 2
OUT_TABLE = "SYNTH_MART.mart_greenprint_extract"

SOURCES = {
    "c360": f"{FEATURES_DB}.ftr_customer_360",
    "credit": f"{FEATURES_DB}.ftr_credit_monthly",
    "deposit": f"{FEATURES_DB}.ftr_deposit_monthly",
    "revenue": f"{FEATURES_DB}.ftr_revenue_monthly",
    "channel": f"{CORE_DB}.core_channel_usage_monthly",
}

# business dates the extract was replayed for after the layout v3 release
# REPLAY = ["2025-03-30", "2025-04-06", "2025-04-13", "2025-04-20"]


def greenprint_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/GREENPRINT/FD_GREENPRINT_" + str(run_date) + "/" + str(period) + ".parquet"


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    first = df.take(1)
    assert len(first) > 0, "No values found in " + tbl_nm


def read_period(spark: SparkSession, key: str, period: str) -> DF:
    return spark.table(SOURCES[key]).where(F.col("period") == period)


# ---------------------------------------------------------------------------
# wide metric builders, one per section
# ---------------------------------------------------------------------------

def relationship_metrics(spark: SparkSession, period: str) -> DF:
    c360 = read_period(spark, "c360", period)
    hh = spark.sql("""
        SELECT cust_id, max(hh_size) AS hh_size
        FROM SYNTH_CORE.core_household
        GROUP BY cust_id
    """)
    df = (c360.select("cust_id",
                      F.round(F.col("tenure_months") / 12.0, 1).alias("tenure_yrs"),
                      F.col("product_cnt").alias("products_held"),
                      "age_yrs")
          .join(hh, "cust_id", "left"))
    return df


def wallet_metrics(spark: SparkSession, period: str) -> DF:
    c360 = read_period(spark, "c360", period).select("cust_id", "total_bal")
    dep = read_period(spark, "deposit", period).select("cust_id", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal")
    df = c360.join(dep, "cust_id", "left").fillna(0, ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal"])
    dep_total = F.col("dda_avg_bal") + F.col("sav_avg_bal") + F.col("cd_avg_bal")
    df = df.withColumn("deposit_share",
                       F.when(F.col("total_bal") > 0, F.least(dep_total / F.col("total_bal"), F.lit(1.0)))
                       .otherwise(F.lit(None)))
    return df


def risk_metrics(spark: SparkSession, period: str, run_date: str) -> DF:
    sc = spark.sql(f"""
        SELECT cust_id, max(score) AS attrition_score, min(score_decile) AS attrition_decile
        FROM {MART_ATTRITION_SCORES}
        WHERE run_date = '{run_date}'
        GROUP BY cust_id
    """)
    cr = read_period(spark, "credit", period).select("cust_id", "utilization_pct", "dpd_max", "bureau_score")
    return sc.join(cr, "cust_id", "full_outer")


def opportunity_metrics(spark: SparkSession, period: str, run_date: str) -> DF:
    nbs = (spark.table(MART_NBS_RECOMMENDATIONS)
           .where(F.col("run_date") == run_date)
           .groupBy("cust_id")
           .agg(F.max("propensity").alias("nbs_top_propensity"), F.count("*").alias("nbs_rec_cnt")))
    rev = read_period(spark, "revenue", period).select("cust_id", "total_rev_12m")
    c360 = read_period(spark, "c360", period).select("cust_id", "product_cnt")
    df = (rev.join(c360, "cust_id", "left")
          .join(nbs, "cust_id", "left")
          .withColumn("rev_upside",
                      F.when(F.col("product_cnt") <= UNDERBANKED_PRODUCTS,
                             F.col("total_rev_12m") * REV_UPSIDE_FACTOR).otherwise(F.lit(0.0)))
          .drop("product_cnt"))
    return df


def service_metrics(spark: SparkSession, period: str) -> DF:
    ch = read_period(spark, "channel", period)
    digital = (ch.where(F.col("channel_cd").isin(DIGITAL_CHANNELS))
               .groupBy("cust_id").agg(F.sum("session_cnt").alias("digital_sessions")))
    branch = (ch.where(F.col("channel_cd").isin(BRANCH_CHANNELS))
              .groupBy("cust_id").agg(F.sum("txn_cnt").alias("branch_txn_cnt")))
    cnt = ch.groupBy("cust_id").agg(F.countDistinct("channel_cd").alias("channel_cnt"))
    return cnt.join(digital, "cust_id", "left").join(branch, "cust_id", "left").fillna(0)


# ---------------------------------------------------------------------------
# unpivot helpers
# ---------------------------------------------------------------------------

def present_metrics(wide: DF, section: str) -> list:
    metrics = SECTION_METRICS[section]
    have = [m for m in metrics if m in wide.columns]
    if len(have) < len(metrics):
        print("section", section, "missing metrics", sorted(set(metrics) - set(have)))
    return have


def stack_sections(spark: SparkSession, wide: DF, sections: list) -> DF:
    """Unpivots sections with stack() over the wide temp view.

    Args:
        spark (SparkSession): Active session.
        wide (DataFrame): one row per customer, one column per metric.
        sections (list): sections to unpivot.

    Returns:
        DataFrame: cust_id, blueprint_section, metric_nm, metric_val
    """
    wide.createOrReplaceTempView("v_gp_wide")
    parts = []
    for sec in sections:
        cols = present_metrics(wide, sec)
        if not cols:
            continue
        expr = stack_expression(cols)
        part = spark.sql(f"SELECT cust_id, '{sec}' AS blueprint_section, {expr} FROM v_gp_wide")
        parts.append(part)
    return reduce(lambda a, b: a.unionByName(b), parts)


def map_sections(wide: DF, sections: list) -> DF:
    # create_map(name1, col1, name2, col2 ...) then explode -> (metric_nm, metric_val)
    parts = []
    for sec in sections:
        kv = []
        for m in SECTION_METRICS[sec]:
            if m not in wide.columns:
                continue
            kv += [F.lit(m), F.col(m).cast(DoubleType())]
        if not kv:
            continue
        part = (wide.select("cust_id", F.create_map(*kv).alias("metrics"))
                .select("cust_id", F.lit(sec).alias("blueprint_section"),
                        F.explode("metrics").alias("metric_nm", "metric_val")))
        parts.append(part)
    return reduce(lambda a, b: a.unionByName(b), parts)


SENTINELS = [-999.0, -9999.0, 999999999.0]   # placeholders the feature jobs use for "unknown"


def drop_sentinels(long_df: DF) -> DF:
    # sentinel values become null; the app shows n/a instead of a silly number
    return long_df.withColumn(
        "metric_val",
        F.when(F.col("metric_val").isin(SENTINELS) | F.isnan("metric_val"), F.lit(None))
        .otherwise(F.col("metric_val")),
    )


def drop_empty_customers(long_df: DF) -> DF:
    # customers whose metrics are all null are not worth a blueprint row
    w = Window.partitionBy("cust_id")
    return (long_df.withColumn("nn", F.count("metric_val").over(w))
            .where(F.col("nn") > 0).drop("nn"))


def clean_values(long_df: DF, mapping: dict) -> DF:
    shares = list(section_mapping.SHARE_METRICS)
    ints = list(section_mapping.INTEGER_METRICS)
    df = (long_df
          .withColumn("metric_val",
                      F.when(F.col("metric_nm").isin(shares) & ((F.col("metric_val") < 0) | (F.col("metric_val") > 1)),
                             F.lit(None)).otherwise(F.col("metric_val")))
          .withColumn("metric_val",
                      F.when(F.col("metric_nm").isin(ints), F.round("metric_val", 0))
                      .otherwise(F.round("metric_val", 4))))
    # metrics that are not in the layout any more get dropped here
    known = list(mapping.keys())
    return df.where(F.col("metric_nm").isin(known))


def attach_rm(spark: SparkSession, df: DF, period: str) -> DF:
    w = Window.partitionBy("cust_id").orderBy(F.col("is_primary").desc(), "a_user_id")
    rm = (spark.table("SYNTH_STAGE.stg_rm_portfolio")
          .where(F.col("snapshot_month") == period)
          .withColumn("rn", F.row_number().over(w))
          .where("rn = 1").select("cust_id", "a_user_id"))
    # greenprints are only for RM-managed customers
    return df.join(rm, "cust_id", "inner")


def section_counts(df: DF) -> None:
    (df.groupBy("blueprint_section")
     .agg(F.countDistinct("cust_id").alias("cust_cnt"), F.count("*").alias("rows"))
     .orderBy("blueprint_section").show(10, False))


def null_share(df: DF) -> None:
    # share of null metric values per metric (sanity, not a hard check)
    (df.groupBy("metric_nm")
     .agg(F.round(F.avg(F.col("metric_val").isNull().cast("double")), 4).alias("null_share"))
     .orderBy(F.col("null_share").desc())
     .show(30, False))


def value_ranges(df: DF) -> DF:
    """Min / max / mean per metric, printed for the run log.

    Args:
        df (DataFrame): long greenprint frame.

    Returns:
        DataFrame: one row per metric with the range stats.
    """
    rng = (df.groupBy("blueprint_section", "metric_nm")
           .agg(F.min("metric_val").alias("min_val"),
                F.max("metric_val").alias("max_val"),
                F.round(F.avg("metric_val"), 4).alias("avg_val"),
                F.count("metric_val").alias("non_null"))
           .orderBy("blueprint_section", "metric_nm"))
    rng.show(40, False)
    return rng


def customers_complete(df: DF) -> int:
    # customers that have every section; the app greys out a blueprint with missing sections
    n_sec = len(SECTION_METRICS)
    full = (df.groupBy("cust_id").agg(F.countDistinct("blueprint_section").alias("secs"))
            .where(F.col("secs") == n_sec).count())
    print("customers with all %s sections: %s" % (n_sec, full))
    return full


def compare_previous(spark: SparkSession, final: DF, business_date: str) -> None:
    """Compares metric averages with the previous extract (large moves are usually a source issue).

    Args:
        spark (SparkSession): Active session.
        final (DataFrame): this run's extract.
        business_date (str): this run's business date.

    Returns:
        None
    """
    prev_bd = (spark.table(OUT_TABLE)
               .where(F.col("business_date") < business_date)
               .agg(F.max("business_date")).first()[0])
    if prev_bd is None:
        print("no previous greenprint extract")
        return
    prev = (spark.table(OUT_TABLE).where(F.col("business_date") == prev_bd)
            .groupBy("metric_nm").agg(F.avg("metric_val").alias("prev_avg")))
    cur = final.groupBy("metric_nm").agg(F.avg("metric_val").alias("cur_avg"))
    moves = (cur.join(prev, "metric_nm", "full_outer")
             .withColumn("pct_move",
                         F.when(F.col("prev_avg") != 0,
                                F.round((F.col("cur_avg") - F.col("prev_avg")) / F.abs(F.col("prev_avg")), 3)))
             .where(F.abs(F.col("pct_move")) > 0.25))
    print("metrics that moved more than 25% vs", prev_bd)
    moves.show(30, False)


def label_report() -> None:
    # prints the layout with labels, handy when the app team asks what a metric means
    for section, metrics in SECTION_METRICS.items():
        print(section)
        for m in metrics:
            print("    %-22s %s" % (m, section_mapping.METRIC_LABELS.get(m, "")))


# def old_unpivot(wide, metrics):
#     # one union per metric, 20 scans of the wide table - replaced by stack()
#     out = None
#     for m in metrics:
#         part = wide.select("cust_id", F.lit(m).alias("metric_nm"), F.col(m).alias("metric_val"))
#         out = part if out is None else out.union(part)
#     return out


def build_wide(spark: SparkSession, period: str, run_date: str) -> DF:
    """Joins the five section builders into one wide frame (one row per customer).

    Full outer joins on purpose: a customer with only a score and no features still
    gets a RISK section.

    Args:
        spark (SparkSession): Active session.
        period (str): yyyymm for the feature tables.
        run_date (str): scoring run date for the mart tables.

    Returns:
        DataFrame: cust_id plus one column per metric.
    """
    rel = relationship_metrics(spark, period)
    wal = wallet_metrics(spark, period)
    risk = risk_metrics(spark, period, run_date)
    opp = opportunity_metrics(spark, period, run_date)
    svc = service_metrics(spark, period)

    wide = rel
    for other in [wal, risk, opp, svc]:
        wide = wide.join(other, "cust_id", "full_outer")
    return wide


def main(spark: SparkSession, business_date: str = None, run_date: str = None, write: bool = True):
    # lots of small dimension joins; let spark broadcast up to 50MB
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))

    business_date = business_date or get_most_recent_business_date(spark)
    run_date = run_date or business_date
    period = period_from_date(business_date)
    print("greenprint", business_date, run_date, period, "layout", section_mapping.LAYOUT_VERSION)

    problems = section_mapping.validate_layout()
    if problems:
        print("layout problems:", problems)

    # metric -> section lookup through a tiny frame (left over from when the layout lived in hive)
    map_df = spark.createDataFrame(section_mapping.mapping_rows(),
                                   ["metric_nm", "blueprint_section", "metric_order", "label"])
    mapping = map_df.rdd.map(lambda r: (r[0], r[1])).collectAsMap()

    wide = build_wide(spark, period, run_date).cache()
    checking_dataframe_values(wide, "greenprint wide")
    print("wide customers:", wide.count())

    long_df = stack_sections(spark, wide, STACK_SECTIONS).unionByName(map_sections(wide, MAP_SECTIONS))
    long_df = drop_sentinels(long_df)
    long_df = clean_values(long_df, mapping)
    long_df = drop_empty_customers(long_df)
    final = (attach_rm(spark, long_df, period)
             .withColumn("business_date", F.lit(business_date))
             .select("cust_id", "a_user_id", "blueprint_section", "metric_nm", "metric_val", "business_date"))

    secs = [r[0] for r in final.select("blueprint_section").distinct().collect()]
    missing = [s for s in SECTION_METRICS if s not in secs]
    print("sections:", sorted(secs), "missing:", missing)
    section_counts(final)
    value_ranges(final)
    customers_complete(final)
    compare_previous(spark, final, business_date)
    # null_share(final)
    print("eeeee", final.count())

    if write:
        write_hive_table_from_schema(spark, final, OUT_TABLE, mode="overwrite")
        invalidate_impala(OUT_TABLE)
        # Coalesce to reduce small files on HDFS write
        path = greenprint_path(run_date, period)
        write_table_from_schema(final.withColumn("period", F.lit(period)).coalesce(8), path, OUT_TABLE)
        print("greenprint parquet ->", path)

    wide.unpersist()
    return final


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--business_date", default=None)
    parser.add_argument("--run_date", default=None, help="scoring run date (defaults to business date)")
    parser.add_argument("--dry", action="store_true")
    parser.add_argument("--label-report", action="store_true", help="print the layout and exit")
    args = parser.parse_args()
    if args.label_report:
        label_report()
        sys.exit(0)
    spark = generate_spark_instance(total_memory=160, total_vcpu=6)
    main(spark, args.business_date, args.run_date, write=not args.dry)
    spark.stop()
