#####################################################################
# recommend.py - Next Best Solution (NBS)
#
# For every scored customer pick the top N product families they don't hold yet.
#   1. candidates   : explode the candidate product list per customer (LATERAL VIEW)
#   2. remove held  : anti join with core_product_holdings
#   3. eligibility  : eligibility_rules.apply_rules (+ RM overrides from SQL Server)
#   4. propensity   : FP-growth affinity x attrition adjustment x segment weight
#   5. rank         : row_number per customer, dense_rank per RM for the RM worklist
# Writes SYNTH_MART.mart_nbs_recommendations and the NBS parquet.
#####################################################################
import os, copy, time
import sys
import argparse
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
from pyspark import StorageLevel
import pyspark.sql.functions as F
from pyspark.sql import functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    period_from_date,
    timed,
)
from synthmart.iq_pipelines.schema_constants import (
    MART_ATTRITION_SCORES,
    MART_NBS_RECOMMENDATIONS,
    DATA_MART_NAME,
    HOME_PATH,
)
from synthmart.next_best_solution import eligibility_rules
from synthmart.next_best_solution.product_affinity import affinity_table, customer_affinity


# Creating variables
data_mart_name = DATA_MART_NAME
CANDIDATE_PRODUCTS = ["DDA", "SAV", "CD", "LOAN", "MORT", "CARD"]
TOP_N = 3
MAX_PER_RM = 400              # RM worklist cap per run
MIN_PROPENSITY = 0.02
SHUFFLE_PARTITIONS = "400"

# segment weights from the 2024 campaign readout
SEGMENT_WEIGHT = {
    "MASS": 1.00,
    "AFFLUENT": 1.15,
    "PRIVATE": 1.25,
    "SMALL_BIZ": 1.10,
    "STUDENT": 0.80,
}

# reason codes (the IQ app translates these)
#   R01 high affinity with a held product
#   R02 retention offer (high attrition score)
#   R03 segment priority
#   R04 tenure milestone
#   R05 digital onboarding (no digital activity)
#   R07 balance growth
REASON_AFFINITY = 0.25
REASON_TENURE_MONTHS = [12, 24, 60, 120]

# old candidate list before CD/MORT were added
# CANDIDATE_PRODUCTS = ["DDA", "SAV", "LOAN", "CARD"]
# TOP_N = 5


def nbs_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/NBS/FD_NBS_" + str(run_date) + "/" + str(period) + ".parquet"


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "Nothing found in " + tbl_nm


def scored_customers(spark: SparkSession, run_date: str) -> DF:
    # one score per customer (champion model only)
    w = Window.partitionBy("cust_id").orderBy(F.col("model_version").desc())
    sc = (spark.table(MART_ATTRITION_SCORES)
          .where(F.col("run_date") == run_date)
          .withColumn("rn", F.row_number().over(w))
          .where("rn = 1")
          .select("cust_id", "score", "score_decile", "score_band"))
    return sc


def customer_profile(spark: SparkSession, period: str) -> DF:
    c360 = spark.sql(f"""
        SELECT cust_id, segment_cd, age_yrs, tenure_months, product_cnt,
               total_bal, total_rev_12m, digital_flag, region_cd
        FROM SYNTH_FEATURES.ftr_customer_360
        WHERE period = '{period}'
    """)
    return c360


def primary_rm(spark: SparkSession, period: str) -> DF:
    rm = spark.sql(
        "SELECT cust_id, a_user_id FROM ("
        " SELECT cust_id, a_user_id, row_number() OVER (PARTITION BY cust_id ORDER BY is_primary DESC, a_user_id) AS rn"
        " FROM SYNTH_STAGE.stg_rm_portfolio WHERE snapshot_month = '" + period + "'"
        ") r WHERE rn = 1"
    )
    return rm


def holdings(spark: SparkSession, period: str) -> DF:
    return (spark.table("SYNTH_CORE.core_product_holdings")
            .where((F.col("period") == period) & (F.col("holding_flag") == 1))
            .select("cust_id", "product_family", "acct_cnt", "tenure_months"))


def explode_candidates(spark: SparkSession, base: DF) -> DF:
    """Explodes the candidate product list per customer.

    Args:
        spark (SparkSession): Active session.
        base (DataFrame): scored customers joined with profile and RM.

    Returns:
        DataFrame: one row per (customer, candidate product family).
    """
    base.createOrReplaceTempView("v_nbs_base")
    arr = ", ".join("'" + p + "'" for p in CANDIDATE_PRODUCTS)
    cand = spark.sql("""
        SELECT b.*, cand.product_family
        FROM v_nbs_base b
        LATERAL VIEW explode(array(""" + arr + """)) cand AS product_family
    """)
    return cand


def remove_held(cand: DF, held: DF) -> DF:
    return cand.join(held.select("cust_id", "product_family"), ["cust_id", "product_family"], "left_anti")


def propensity(cand: DF, cust_aff: DF) -> DF:
    """Combines affinity, segment weight and the retention adjustment.

    Args:
        cand (DataFrame): eligible candidates with score, segment_cd.
        cust_aff (DataFrame): customer x family affinity from product_affinity.

    Returns:
        DataFrame: candidates with propensity (capped at 0.99).
    """
    # affinity is the base, retention and segment adjust it
    seg_expr = F.lit(1.0)
    for seg, wgt in SEGMENT_WEIGHT.items():
        seg_expr = F.when(F.col("segment_cd") == seg, F.lit(wgt)).otherwise(seg_expr)

    df = (cand.join(cust_aff, ["cust_id", "product_family"], "left")
          .withColumn("affinity", F.coalesce(F.col("affinity"), F.lit(MIN_PROPENSITY)))
          .withColumn("seg_wgt", seg_expr)
          # high-risk customers get a boost on sticky products (DDA, SAV)
          .withColumn("retention_adj",
                      F.when((F.col("score") >= 0.65) & F.col("product_family").isin("DDA", "SAV"), 1.20)
                      .when(F.col("score") >= 0.65, 1.05)
                      .otherwise(1.0))
          .withColumn("propensity", F.round(F.col("affinity") * F.col("seg_wgt") * F.col("retention_adj"), 6))
          .withColumn("propensity", F.least(F.col("propensity"), F.lit(0.99))))
    return df


def reason_codes(df: DF) -> DF:
    reasons = F.concat_ws(
        ";",
        F.when(F.col("affinity") >= REASON_AFFINITY, F.lit("R01")),
        F.when(F.col("score") >= 0.65, F.lit("R02")),
        F.when(F.col("seg_wgt") > 1.0, F.lit("R03")),
        F.when(F.col("tenure_months").isin(REASON_TENURE_MONTHS), F.lit("R04")),
        F.when(F.col("digital_flag") == 0, F.lit("R05")),
        F.when(F.col("total_bal") > 250000, F.lit("R07")),
    )
    df = df.withColumn("reason_cd", F.when(reasons == "", F.lit("R00")).otherwise(reasons))
    return df


def rank_recommendations(df: DF) -> DF:
    # per customer ranking
    w_cust = Window.partitionBy("cust_id").orderBy(F.col("propensity").desc(), F.col("product_family"))
    df = df.withColumn("rec_rank", F.row_number().over(w_cust)).where(F.col("rec_rank") <= TOP_N)

    # per RM: keep the best MAX_PER_RM customers (by their #1 propensity) so the worklist is usable
    best = df.where(F.col("rec_rank") == 1).select("cust_id", F.col("propensity").alias("best_prop"))
    w_rm = Window.partitionBy("a_user_id").orderBy(F.col("best_prop").desc(), "cust_id")
    keep = (best.join(df.select("cust_id", "a_user_id").distinct(), "cust_id")
            .withColumn("rm_rank", F.dense_rank().over(w_rm))
            .where((F.col("rm_rank") <= MAX_PER_RM) | F.col("a_user_id").isNull())
            .select("cust_id"))
    df = df.join(keep, "cust_id", "inner")
    df = df.withColumn("rec_rank", F.col("rec_rank").cast("tinyint"))
    return df


def drop_helper_cols(df: DF) -> DF:
    keep = ["cust_id", "a_user_id", "rec_rank", "product_family", "propensity", "reason_cd", "run_date"]
    extra = []
    for c in keep:
        if c not in df.columns:
            print("missing output column", c)
            extra.append(c)
    return df.select(*[c for c in keep if c not in extra])


def rank_summary(df: DF) -> None:
    # small pandas table for the run log
    pdf = (df.groupBy("rec_rank", "product_family")
           .agg(F.count("*").alias("n"), F.round(F.avg("propensity"), 4).alias("avg_prop"))
           .orderBy("rec_rank", "product_family")
           .toPandas())
    print(pdf.to_string(index=False))


def validate_output(final: DF) -> list:
    """Hard checks on the recommendation frame before it is written.

    Args:
        final (DataFrame): output of build().

    Returns:
        list: problems found; empty when the frame is fine.
    """
    problems = []

    # one row per customer and rank
    dups = final.groupBy("cust_id", "rec_rank").count().where(F.col("count") > 1).count()
    if dups:
        problems.append("duplicate (cust_id, rec_rank): %s" % dups)

    # the same family twice for one customer means the anti join failed
    fam_dups = final.groupBy("cust_id", "product_family").count().where(F.col("count") > 1).count()
    if fam_dups:
        problems.append("duplicate (cust_id, product_family): %s" % fam_dups)

    # ranks must be 1..k without gaps
    gaps = (final.groupBy("cust_id")
            .agg(F.max("rec_rank").alias("mx"), F.count("*").alias("n"))
            .where(F.col("mx") != F.col("n")).count())
    if gaps:
        problems.append("rank gaps: %s" % gaps)

    bad_prop = final.where((F.col("propensity") <= 0) | (F.col("propensity") >= 1)).count()
    if bad_prop:
        problems.append("propensity out of (0,1): %s" % bad_prop)

    for p in problems:
        print("NBS CHECK FAILED:", p)
    return problems


def previous_run_churn(spark: SparkSession, final: DF, run_date: str) -> float:
    # share of customers whose #1 recommendation changed vs the previous run
    prev_rd = (spark.table(MART_NBS_RECOMMENDATIONS)
               .where(F.col("run_date") < run_date)
               .agg(F.max("run_date")).first()[0])
    if prev_rd is None:
        print("no previous NBS run")
        return 0.0
    prev = (spark.table(MART_NBS_RECOMMENDATIONS)
            .where((F.col("run_date") == prev_rd) & (F.col("rec_rank") == 1))
            .select("cust_id", F.col("product_family").alias("prev_family")))
    cur = final.where(F.col("rec_rank") == 1).select("cust_id", "product_family")
    both = cur.join(prev, "cust_id", "inner")
    n = both.count()
    changed = both.where(F.col("product_family") != F.col("prev_family")).count()
    churn = changed / float(n) if n else 0.0
    print("top-1 churn vs %s: %.3f (%s of %s)" % (prev_rd, churn, changed, n))
    return churn


def family_share(final: DF) -> None:
    # share of each family in the #1 slot; one family above 60% usually means the affinity table is stale
    top = final.where(F.col("rec_rank") == 1)
    total = top.count() or 1
    (top.groupBy("product_family").count()
     .withColumn("share", F.round(F.col("count") / F.lit(float(total)), 3))
     .orderBy(F.col("share").desc())
     .show(10, False))


def coverage(scores: DF, final: DF) -> float:
    """Share of scored customers that got at least one recommendation.

    Customers drop out when they already hold every candidate family, fail every
    eligibility rule, or fall below MIN_PROPENSITY.

    Args:
        scores (DataFrame): scored customers (cust_id).
        final (DataFrame): recommendations.

    Returns:
        float: coverage between 0 and 1.
    """
    n_scored = scores.select("cust_id").distinct().count()
    n_rec = final.select("cust_id").distinct().count()
    cov = n_rec / float(n_scored) if n_scored else 0.0
    print("NBS coverage: %.3f (%s of %s scored customers)" % (cov, n_rec, n_scored))
    if cov < 0.50:
        print("WARNING: coverage below 50%, check holdings / eligibility inputs")
    return cov


def rm_worklist_sizes(final: DF) -> None:
    # customers per RM after the MAX_PER_RM cap; unassigned customers show up as null
    sizes = final.where(F.col("rec_rank") == 1).groupBy("a_user_id").agg(F.count("*").alias("cust_cnt"))
    (sizes.agg(F.count("*").alias("rms"),
               F.min("cust_cnt").alias("min"),
               F.expr("percentile_approx(cust_cnt, 0.5)").alias("p50"),
               F.max("cust_cnt").alias("max"))
     .show(1, False))


def explain_customer(df: DF, cust_id: str) -> None:
    # debug helper for RM questions ("why was this customer offered a CD?")
    (df.where(F.col("cust_id") == cust_id)
     .select("cust_id", "product_family", "affinity", "seg_wgt", "retention_adj", "propensity", "reason_cd")
     .orderBy(F.col("propensity").desc())
     .show(20, False))


# def old_propensity(cand):
#     # v1: flat prior per family times segment weight, no affinity
#     prior = F.when(F.col("product_family") == "DDA", 0.3).when(F.col("product_family") == "SAV", 0.2).otherwise(0.05)
#     return cand.withColumn("propensity", prior * F.col("seg_wgt"))


@timed
def build(spark: SparkSession, run_date: str, period: str, environment: str) -> DF:
    scores = scored_customers(spark, run_date)
    checking_dataframe_values(scores, MART_ATTRITION_SCORES)

    base = (scores.join(customer_profile(spark, period), "cust_id", "inner")
            .join(primary_rm(spark, period), "cust_id", "left"))
    base = base.persist(StorageLevel.MEMORY_AND_DISK)
    print("base customers", base.count())

    held = holdings(spark, period).cache()
    cand = remove_held(explode_candidates(spark, base), held)

    credit = eligibility_rules.credit_profile(spark, period)
    overrides = eligibility_rules.read_overrides(spark, environment, HOME_PATH)
    elig = eligibility_rules.apply_rules(cand, credit, overrides)
    # eligibility_rules.knockout_summary(cand, elig)

    aff = affinity_table(spark, period)
    cust_aff = customer_affinity(held, aff)

    scored = reason_codes(propensity(elig, cust_aff))
    scored = scored.where(F.col("propensity") >= MIN_PROPENSITY)
    # coverage check against the scored population (cheap, base is persisted)
    # coverage(scores, scored)
    ranked = rank_recommendations(scored).withColumn("run_date", F.lit(run_date))
    final = drop_helper_cols(ranked)

    base.unpersist()
    held.unpersist()
    return final


def main(spark: SparkSession, run_date: str = None, write: bool = True):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    spark.conf.set("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)

    if run_date is None:
        run_date = spark.table(MART_ATTRITION_SCORES).agg(F.max("run_date")).first()[0]
    run_date = run_date or get_most_recent_business_date(spark)
    period = period_from_date(run_date)
    print("NBS run_date", run_date, "period", period)
    # NOTE: the score run_date and the holdings period can drift by a month around year end;
    # we always take the period of the score run (that is what the RMs see in IQ)

    final = build(spark, run_date, period, environment)
    checking_dataframe_values(final, "nbs final")
    print(final.count())
    rank_summary(final)
    problems = validate_output(final)
    if problems and os.getenv("NBS_STRICT", "1") == "1":
        raise ValueError("NBS output failed checks: %s" % problems)
    family_share(final)
    rm_worklist_sizes(final)
    previous_run_churn(spark, final, run_date)

    # print("eeeee")
    # final.where("cust_id = 'C000000123'").show(10, False)

    if not write:
        return final

    write_hive_table_from_schema(spark, final, MART_NBS_RECOMMENDATIONS, mode="overwrite")
    invalidate_impala(MART_NBS_RECOMMENDATIONS)

    # Coalesce to reduce small files on HDFS write
    path = nbs_path(run_date, period)
    final.withColumn("period", F.lit(period)).coalesce(10).write.mode("overwrite").partitionBy("run_date").parquet(path)
    print("NBS parquet ->", path)
    return final


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", default=None)
    parser.add_argument("--no-write", action="store_true")
    args = parser.parse_args()
    spark = generate_spark_instance(total_memory=200, total_vcpu=8)
    main(spark, args.run_date, write=not args.no_write)
    spark.stop()
