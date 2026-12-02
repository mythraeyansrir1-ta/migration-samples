import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from synthmart.data_engineering.utils import (
    get_most_recent_business_date,
    date_minus_days,
    period_from_date,
)
from synthmart.iq_pipelines.schema_constants import MART_DEPOSIT_TRENDS


# Deposit trends per customer -> SYNTH_MART.mart_deposit_trends
# balance today vs 30 and 90 days back (nearest business date on or before)

# Creating variables
SHARP_DROP_PCT = -0.40      # 40% drop in 90 days = SHARP_DOWN
DROP_PCT = -0.10
GROW_PCT = 0.10
MIN_BAL = 500.00            # tiny balances flap between UP/DOWN every day, keep them FLAT
EXCLUDED_FAMILIES = ["CARD", "LOAN", "MORT"]   # not deposits

# old thresholds (before the 2025 recalibration)
# SHARP_DROP_PCT = -0.50
# DROP_PCT = -0.15


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "no rows for " + tbl_nm


def nearest_business_date(spark: SparkSession, target: str) -> str:
    # weekends / holidays have no balance partition
    row = (spark.table("SYNTH_STAGE.stg_business_calendar")
           .where((F.col("is_business_day") == 1) & (F.col("cal_date") <= F.lit(target)))
           .agg(F.max("cal_date").alias("d")).first())
    return row["d"].strftime("%Y-%m-%d") if row and row["d"] else target


def balances_on(spark: SparkSession, business_date: str, alias: str) -> DF:
    # deposit balance per customer on one business date
    df = spark.sql(f"""
        SELECT cust_id, sum(ledger_bal) AS {alias}
        FROM SYNTH_CORE.core_daily_balances
        WHERE business_date = '{business_date}'
          AND product_family <> 'CARD'
        GROUP BY cust_id
    """)
    return df


def primary_rm(spark: SparkSession, period: str) -> DF:
    w = Window.partitionBy("cust_id").orderBy(F.col("is_primary").desc(), "a_user_id")
    rm = (spark.table("SYNTH_STAGE.stg_rm_portfolio")
          .where(F.col("snapshot_month") == period)
          .withColumn("rn", F.row_number().over(w))
          .where("rn = 1")
          .select("cust_id", "a_user_id"))
    return rm


def classify(df: DF) -> DF:
    pct90 = (F.col("bal_now") - F.col("bal_90d")) / F.when(F.col("bal_90d") > 0, F.col("bal_90d"))
    df = df.withColumn("pct_90d", pct90)
    df = df.withColumn(
        "trend_flag",
        F.when(F.col("bal_now") < MIN_BAL, "FLAT")
        .when(F.col("pct_90d") <= SHARP_DROP_PCT, "SHARP_DOWN")
        .when(F.col("pct_90d") <= DROP_PCT, "DOWN")
        .when(F.col("pct_90d") >= GROW_PCT, "UP")
        .otherwise("FLAT"),
    )
    return df


def trend_summary(out: DF) -> None:
    # distribution of the flags, SHARP_DOWN should stay under ~3% of customers
    (out.groupBy("trend_flag")
     .agg(F.count("*").alias("n"),
          F.round(F.avg("bal_change_90d"), 2).alias("avg_chg_90d"),
          F.round(F.sum("bal_now"), 2).alias("bal_now"))
     .orderBy("trend_flag")
     .show(10, False))


def sharp_share(out: DF) -> float:
    total = out.count()
    if total == 0:
        return 0.0
    share = out.where(F.col("trend_flag") == "SHARP_DOWN").count() / float(total)
    if share > 0.03:
        print("WARNING: SHARP_DOWN share %.3f is above 3%%, check the 90 day balance partition" % share)
    return share


def no_rm_customers(out: DF) -> int:
    # customers without a primary RM still go in the mart, IQ filters them out
    n = out.where(F.col("a_user_id").isNull()).count()
    print("deposit trend rows without RM:", n)
    return n


def main(spark: SparkSession, business_date: str = None):
    business_date = business_date or get_most_recent_business_date(spark)
    period = period_from_date(business_date)
    d30 = nearest_business_date(spark, date_minus_days(business_date, 30))
    d90 = nearest_business_date(spark, date_minus_days(business_date, 90))
    print("deposit trends", business_date, d30, d90)

    now = balances_on(spark, business_date, "bal_now").cache()
    checking_dataframe_values(now, "core_daily_balances " + business_date)

    joined = (now.join(balances_on(spark, d30, "bal_30d"), "cust_id", "left")
              .join(balances_on(spark, d90, "bal_90d"), "cust_id", "left")
              .fillna(0.0, ["bal_30d", "bal_90d"]))
    joined.createOrReplaceTempView("v_dep_bal")

    changes = spark.sql("""
        SELECT cust_id, bal_now, bal_30d, bal_90d,
               bal_now - bal_30d AS bal_change_30d,
               bal_now - bal_90d AS bal_change_90d
        FROM v_dep_bal
    """)

    out = (classify(changes)
           .join(primary_rm(spark, period), "cust_id", "left")
           .withColumn("business_date", F.lit(business_date)))

    # print("eeeee")
    # out.groupBy("trend_flag").count().show()
    print(out.count())

    trend_summary(out)
    sharp_share(out)
    no_rm_customers(out)

    write_hive_table_from_schema(spark, out, MART_DEPOSIT_TRENDS, mode="overwrite")
    invalidate_impala(MART_DEPOSIT_TRENDS)
    now.unpersist()
    return out


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=80, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
