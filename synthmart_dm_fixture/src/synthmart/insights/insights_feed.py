import os, copy, time
import sys
import json
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import *
from synthmart.iq_pipelines.schema_constants import (
    MART_ATTRITION_SCORES,
    MART_NBS_RECOMMENDATIONS,
    MART_DEPOSIT_TRENDS,
    MART_CREDIT_EXPOSURE,
    MART_INSIGHTS_FEED,
)
from synthmart.iq_pipelines.schema_constants import DATA_MART_NAME


#####################################################################
# insights_feed.py
#
# Builds the RM insight feed (SYNTH_MART.mart_insights_feed) from the other marts:
#   SERVICE  - high attrition score            (mart_attrition_scores)
#   PRODUCT  - top next best solution          (mart_nbs_recommendations)
#   DIGITAL  - nbs reason R05 (digital onboarding)
#   BALANCE  - deposits trending down          (mart_deposit_trends)
#   CREDIT   - high utilisation / risk band    (mart_credit_exposure)
# Also writes the INSIGHTS parquet for the app team's sandbox.
#####################################################################

# Creating variables
data_mart_name = DATA_MART_NAME
SCORE_THRESHOLD = 0.65
UTIL_THRESHOLD = 0.85
MAX_INSIGHTS_PER_CUST = 6
TXT_MAX = 400

# run dates we re-ran after the scoring bug (kept for reference)
# RERUN_DATES = ["2025-05-25", "2025-06-01", "2025-06-08"]


class InsightBuffer(object):
    """Plain python holder for the insight rule definitions (no Spark in here)."""

    def __init__(self):

        self._rules = []

        self._seen = set()


    def add(self, insight_type, priority, template, source):

        key = (insight_type, template)
        if key in self._seen:
            return self
        self._seen.add(key)
        self._rules.append({
            "insight_type": insight_type,
            "priority": int(priority),
            "template": template,
            "source": source,
        })
        return self


    def collect(self):

        # returns a copy so callers can't mutate the buffer
        return [dict(r) for r in self._rules]


    def __len__(self):

        return len(self._rules)


def default_rules() -> InsightBuffer:
    buf = InsightBuffer()
    buf.add("SERVICE", 1, "Attrition risk is high (score {score}); schedule a review call", "scores")
    buf.add("PRODUCT", 3, "Customer is a good fit for {product_family} (propensity {propensity})", "nbs")
    buf.add("DIGITAL", 4, "Customer has not enrolled in digital banking; offer onboarding", "nbs")
    buf.add("BALANCE", 2, "Deposits down {bal_change_90d} over 90 days ({trend_flag})", "deposit_trends")
    buf.add("CREDIT", 2, "Card utilisation at {utilization_pct}; risk band {risk_band}", "credit_exposure")
    # buf.add("BALANCE", 5, "Large inflow in last 30 days", "deposit_trends")
    return buf


def insights_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/INSIGHTS/FD_INSIGHTS_" + str(run_date) + "/" + str(period) + ".parquet"


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    assert len(df.take(1)) > 0, "no values in " + tbl_nm


def latest_partition(spark: SparkSession, table: str, col: str, upto: str) -> str:
    # the marts are not always refreshed on the same day, take the newest partition <= upto
    row = spark.table(table).where(F.col(col) <= upto).agg(F.max(col).alias("p")).first()
    return row["p"] if row else upto


def service_insights(spark: SparkSession, run_date: str) -> DF:
    df = spark.sql(f"""
        SELECT s.cust_id,
               'SERVICE' AS insight_type,
               concat('Attrition risk is high (score ', cast(round(s.score, 2) AS string),
                      '); schedule a review call') AS insight_txt,
               CASE WHEN s.score_decile = 1 THEN 1 ELSE 2 END AS priority
        FROM {MART_ATTRITION_SCORES} s
        WHERE s.run_date = '{run_date}'
          AND s.score >= {SCORE_THRESHOLD}
    """)
    return df


def product_insights(spark: SparkSession, run_date: str) -> DF:
    nbs = spark.table(MART_NBS_RECOMMENDATIONS).where(F.col("run_date") == run_date)
    top = nbs.where(F.col("rec_rank") == 1)
    prod = top.select(
        "cust_id",
        F.lit("PRODUCT").alias("insight_type"),
        F.concat(F.lit("Customer is a good fit for "), F.col("product_family"),
                 F.lit(" (propensity "), F.format_number("propensity", 2), F.lit(")")).alias("insight_txt"),
        F.lit(3).alias("priority"),
    )
    digital = (nbs.where(F.col("reason_cd").contains("R05"))
               .select("cust_id").distinct()
               .withColumn("insight_type", F.lit("DIGITAL"))
               .withColumn("insight_txt", F.lit("Customer has not enrolled in digital banking; offer onboarding"))
               .withColumn("priority", F.lit(4)))
    return prod.unionByName(digital)


def balance_insights(spark: SparkSession, business_date: str) -> DF:
    bd = latest_partition(spark, MART_DEPOSIT_TRENDS, "business_date", business_date)
    q = ("SELECT cust_id, 'BALANCE' AS insight_type, "
         "concat('Deposits down ', format_number(abs(bal_change_90d), 0), ' over 90 days (', trend_flag, ')') AS insight_txt, "
         "CASE WHEN trend_flag = 'SHARP_DOWN' THEN 1 ELSE 2 END AS priority "
         "FROM SYNTH_MART.mart_deposit_trends "
         "WHERE business_date = '" + str(bd) + "' AND trend_flag IN ('DOWN', 'SHARP_DOWN')")
    return spark.sql(q)


def credit_insights(spark: SparkSession, period: str) -> DF:
    cr = spark.table(MART_CREDIT_EXPOSURE).where(F.col("period") == period)
    out = (cr.where((F.col("utilization_pct") >= UTIL_THRESHOLD) | (F.col("risk_band") == "HIGH"))
           .select("cust_id",
                   F.lit("CREDIT").alias("insight_type"),
                   F.concat(F.lit("Card utilisation at "), F.format_number(F.col("utilization_pct") * 100, 0),
                            F.lit("%; risk band "), F.col("risk_band")).alias("insight_txt"),
                   F.when(F.col("risk_band") == "HIGH", 1).otherwise(2).alias("priority")))
    return out


def rm_lookup(spark: SparkSession, run_date: str, period: str) -> DF:
    # NBS already carries the primary RM, credit exposure is the fallback
    nbs_rm = spark.sql(
        f"SELECT cust_id, max(a_user_id) AS rm_nbs FROM SYNTH_MART.mart_nbs_recommendations WHERE run_date = '{run_date}' GROUP BY cust_id"
    )
    cr_rm = (spark.table(MART_CREDIT_EXPOSURE).where(F.col("period") == period)
             .groupBy("cust_id").agg(F.max("a_user_id").alias("rm_cr")))
    return (nbs_rm.join(cr_rm, "cust_id", "full_outer")
            .select("cust_id", F.coalesce("rm_nbs", "rm_cr").alias("a_user_id")))


def align(frames: list) -> list:
    # all insight frames need the same column order for the union
    cols = ["cust_id", "insight_type", "insight_txt", "priority"]
    out = []
    for f in frames:
        missing = [c for c in cols if c not in f.columns]
        if missing:
            print("frame missing columns", missing)
            continue
        out.append(f.select(*cols))
    return out


def rules_frame(spark: SparkSession, rules: list) -> DF:
    schema = StructType([StructField("insight_type", StringType(), True),
                         StructField("source", StringType(), True)])
    return spark.createDataFrame([(r["insight_type"], r["source"]) for r in rules], schema)


def dedupe_texts(df: DF) -> DF:
    # the same customer can get the same CREDIT text from two risk bands on a re-run
    w = Window.partitionBy("cust_id", "insight_type", "insight_txt").orderBy(F.col("priority").asc())
    return df.withColumn("dn", F.row_number().over(w)).where("dn = 1").drop("dn")


def priority_mix(df: DF) -> None:
    # priority 1 should be a small share, the RMs ignore the feed when everything is red
    (df.groupBy("insight_type", "priority")
     .agg(F.count("*").alias("n"))
     .orderBy("insight_type", "priority")
     .show(30, False))


def rm_coverage(df: DF) -> int:
    no_rm = df.where(F.col("a_user_id").isNull()).select("cust_id").distinct().count()
    if no_rm:
        print("customers with insights but no RM:", no_rm)
    return no_rm


# def old_service_insights(spark, run_date):
#     # used score_band instead of the score threshold; HIGH band moved every month
#     return spark.sql(f"""
#         select cust_id, 'SERVICE' as insight_type, 'Attrition risk is high' as insight_txt, 1 as priority
#         from SYNTH_MART.mart_attrition_scores where run_date = '{run_date}' and score_band = 'HIGH'
#     """)


def main(spark: SparkSession, business_date: str = None, run_date: str = None):
    business_date = business_date or get_most_recent_business_date(spark)
    run_date = run_date or latest_partition(spark, MART_ATTRITION_SCORES, "run_date", business_date)
    period = period_from_date(business_date)
    print("insights feed", business_date, run_date, period)

    buf = default_rules()
    rules = buf.collect()
    print("insight rules:", json.dumps([r["insight_type"] for r in rules]))

    frames = align([
        service_insights(spark, run_date),
        product_insights(spark, run_date),
        balance_insights(spark, business_date),
        credit_insights(spark, period),
    ])
    allins = frames[0]
    for f in frames[1:]:
        allins = allins.unionByName(f)

    allins = dedupe_texts(allins)
    allins = allins.cache()
    checking_dataframe_values(allins, "insight union")
    allins.createOrReplaceTempView("v_insights_all")

    # keep the most important insights per customer
    ranked = spark.sql("""
        SELECT cust_id, insight_type, insight_txt, priority,
               row_number() OVER (PARTITION BY cust_id ORDER BY priority ASC, insight_type) AS rn
        FROM v_insights_all
    """).where(F.col("rn") <= MAX_INSIGHTS_PER_CUST).drop("rn")

    final = (ranked.join(rm_lookup(spark, run_date, period), "cust_id", "left")
             .join(rules_frame(spark, rules), "insight_type", "left")
             .withColumn("insight_txt", F.substring("insight_txt", 1, TXT_MAX))
             .withColumn("priority", F.col("priority").cast("smallint"))
             .withColumn("created_dt", F.to_date(F.lit(business_date)))
             .withColumn("business_date", F.lit(business_date))
             .drop("source"))

    # type counts for the run log (small: 5 rows)
    type_counts = final.groupBy("insight_type").count().collect()
    print({r["insight_type"]: r["count"] for r in type_counts})
    print(final.count())
    # print("eeeee")
    # final.show(20, False)

    unknown = [r["insight_type"] for r in type_counts if r["insight_type"] not in [x["insight_type"] for x in buf.collect()]]
    if unknown:
        print("WARNING: insight types without a rule:", unknown)

    priority_mix(final)
    rm_coverage(final)

    write_hive_table_from_schema(spark, final, MART_INSIGHTS_FEED, mode="overwrite")
    invalidate_impala(MART_INSIGHTS_FEED)

    # Coalesce to reduce small files on HDFS write
    path = insights_path(run_date, period)
    final.withColumn("period", F.lit(period)).coalesce(10).write.mode("overwrite").partitionBy("insight_type").parquet(path)
    print("wrote", path)

    allins.unpersist()
    return final


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
