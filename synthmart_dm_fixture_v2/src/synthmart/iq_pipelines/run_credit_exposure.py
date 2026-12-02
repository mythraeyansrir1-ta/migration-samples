"""Credit exposure -> IQ_CreditExposure.

Adds a utilisation band next to the model's risk band, checks null rates on the
money columns, and compares the extract size with the row count the audit job
recorded for the source table.
"""
import os
import sys
import time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_CREDIT_EXPOSURE,
    IQ_CREDIT_EXPOSURE_COLS,
    IQ_TABLE_MAP,
    HOME_PATH,
    DEFAULT_PERIOD,
)
from synthmart.iq_pipelines.iq_utils import null_rate_check, row_count_vs_audit


# exposure above this goes to the credit officers' list as well
LARGE_EXPOSURE = 2500000
NUMERIC_COLS = ["total_exposure", "utilization_pct"]


def exposure_with_bands(spark: SparkSession, period: str) -> DF:
    return spark.sql(f"""
        SELECT cust_id,
               a_user_id AS CBM,
               CAST(total_exposure AS DECIMAL(20,2)) AS total_exposure,
               utilization_pct,
               coalesce(risk_band, 'UNRATED') AS risk_band,
               CASE WHEN utilization_pct IS NULL THEN 'N/A'
                    WHEN utilization_pct >= 0.90 THEN 'OVER 90'
                    WHEN utilization_pct >= 0.75 THEN '75-90'
                    WHEN utilization_pct >= 0.50 THEN '50-75'
                    WHEN utilization_pct >= 0.25 THEN '25-50'
                    ELSE 'UNDER 25' END AS util_band,
               period
        FROM SYNTH_MART.mart_credit_exposure
        WHERE period = '{period}'
    """)


def type_check(df: DF) -> None:
    # money columns must stay numeric after the CASE/casts above
    for c in NUMERIC_COLS:
        dtype = dict(df.dtypes)[c]
        assert dtype.startswith("decimal") or dtype in ("double", "float"), f"{c} is {dtype}"


def large_exposures(df: DF) -> int:
    big = df.where(F.col("total_exposure") >= LARGE_EXPOSURE)
    n = big.count()
    print("large exposures:", n)
    if n:
        big.orderBy(F.col("total_exposure").desc()).select("cust_id", "CBM", "total_exposure", "risk_band") \
            .show(10, False)
    return n


def band_consistency(df: DF) -> int:
    # a LOW risk band with utilisation over 90% usually means the bureau score is stale
    odd = df.where((F.col("risk_band") == "LOW") & (F.col("util_band") == "OVER 90")).count()
    print("LOW risk / OVER 90 utilisation customers:", odd)
    return odd


def rm_exposure_top(df: DF, n: int = 10) -> None:
    # top RMs by total exposure for the credit committee pack
    (df.where(F.col("CBM").isNotNull())
     .groupBy("CBM")
     .agg(F.sum("total_exposure").alias("exposure"), F.countDistinct("cust_id").alias("customers"))
     .orderBy(F.col("exposure").desc())
     .show(n, False))


def unrated_share(df: DF) -> float:
    # UNRATED = no risk band from the model; mostly brand new customers
    total = df.count() or 1
    unrated = df.where(F.col("risk_band") == "UNRATED").count()
    share = unrated / float(total)
    print("unrated share: %.3f" % share)
    if share > 0.05:
        print("WARNING: more than 5% of exposures unrated")
    return share


# util bands before the 2025 credit policy (5 bands -> 6 bands with N/A)
# OLD_UTIL_BANDS = [(0.80, "HIGH"), (0.50, "MED"), (0.0, "LOW")]


def main(spark: SparkSession, period: str = DEFAULT_PERIOD):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_CREDIT_EXPOSURE]

    df = exposure_with_bands(spark, period)

    type_check(df)
    null_rate_check(df, NUMERIC_COLS + ["risk_band"], iq_table, max_rate=0.02)

    # the audit job counts by business_date; for monthly tables it records the period end date
    period_end = period[:4] + "-" + period[4:] + "-31"
    if not row_count_vs_audit(spark, df, MART_CREDIT_EXPOSURE, period_end):
        print("WARNING: credit exposure row count is off vs audit, loading anyway")

    large_exposures(df)
    band_consistency(df)
    unrated_share(df)
    rm_exposure_top(df)
    df.groupBy("risk_band", "util_band").count().orderBy("risk_band", "util_band").show(40, False)

    t0 = time.time()
    write_data_to_db_env(df.select(*IQ_CREDIT_EXPOSURE_COLS), iq_table, environment, HOME_PATH)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=[period])
    print("credit exposure loaded in %.1fs" % (time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PERIOD)
    spark.stop()
