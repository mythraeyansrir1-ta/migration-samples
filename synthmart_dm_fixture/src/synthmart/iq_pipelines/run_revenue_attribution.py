import os, time
import sys

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (MART_REVENUE_ATTRIBUTION, IQ_REVENUE_ATTR_COLS,
                                                     IQ_TABLE_MAP, DEFAULT_PERIOD)


# revenue attribution -> IQ_RevenueAttribution
# attribution_pct should add to 1 per customer; small rounding drift is re-normalised here,
# anything bigger than TOLERANCE fails the job.
TOLERANCE = 0.02


def renormalise(df: DF) -> DF:
    w = Window.partitionBy("cust_id")
    df = df.withColumn("pct_total", F.sum("attribution_pct").over(w))
    df = df.withColumn("attribution_pct",
                       F.when(F.col("pct_total") > 0, F.col("attribution_pct") / F.col("pct_total"))
                       .otherwise(F.lit(None)))
    return df


def drift_check(df: DF) -> None:
    drift = df.where(F.abs(F.col("pct_total") - 1.0) > TOLERANCE)
    n = drift.count()
    print("customers with attribution drift >", TOLERANCE, ":", n)
    if n:
        drift.select("cust_id", "pct_total").distinct().show(10, False)
    assert n == 0, "attribution percentages do not add up"


def family_totals(df: DF) -> DF:
    """Revenue and average attribution by product family, for the run log.

    Args:
        df (DataFrame): Attribution rows for one period.

    Returns:
        DataFrame: product_family, cust_cnt, rev_amt, avg_pct.
    """
    tot = (
        df.groupBy("product_family")
        .agg(F.countDistinct("cust_id").alias("cust_cnt"),
             F.round(F.sum("rev_amt"), 2).alias("rev_amt"),
             F.round(F.avg("attribution_pct"), 4).alias("avg_pct"))
        .orderBy(F.col("rev_amt").desc())
    )
    tot.show(30, False)
    return tot


def single_product_share(df: DF) -> float:
    # customers whose revenue is 100% one product - the cross-sell team tracks this
    per_cust = df.groupBy("cust_id").agg(F.max("attribution_pct").alias("mx"))
    total = per_cust.count()
    single = per_cust.where(F.col("mx") >= 0.999).count()
    share = single / float(total) if total else 0.0
    print("single product revenue share: %.3f" % share)
    return share


# def old_attribution(spark, period):
#     # before insights.revenue_attribution existed we split revenue evenly
#     rev = spark.table("SYNTH_CORE.core_revenue_monthly").where("period = '" + period + "'")
#     w = Window.partitionBy("cust_id")
#     return rev.withColumn("attribution_pct", F.lit(1.0) / F.count("*").over(w))


def main(spark: SparkSession, period: str = DEFAULT_PERIOD):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_REVENUE_ATTRIBUTION]

    df = spark.table(MART_REVENUE_ATTRIBUTION).where(F.col("period") == period).cache()
    print("rows:", df.count())

    df = renormalise(df)
    drift_check(df)

    # negative revenue lines (fee reversals) are kept but flagged in the log
    neg = df.where(F.col("rev_amt") < 0).count()
    print("negative revenue lines:", neg)
    family_totals(df)
    single_product_share(df)

    # df = df.where(F.col("rev_amt") != 0)   # app team wants zero rows for the product grid

    out = df.select(*IQ_REVENUE_ATTR_COLS)
    write_data_to_db_env(out, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[period])
    df.unpersist()


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=80, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PERIOD)
    spark.stop()
