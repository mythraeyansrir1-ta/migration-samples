"""Credit exposure per customer for the RM book (SYNTH_MART.mart_credit_exposure).

Exposure = loan balance + card balance + undrawn card limit at 50% (CCF).
Utilisation is recomputed from balances because the bureau value lags a month.
"""
import os, sys
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from lakeio.io import write_hive_table_from_schema
from synthmart.data_engineering.utils import *


# Creating variables
CCF_UNDRAWN = 0.50
RISK_BANDS = [
    # (band, min bureau score, max utilisation)
    ("LOW", 740, 0.30),
    ("MED", 660, 0.70),
    ("HIGH", 0, 9.99),
]
DPD_HIGH = 60
OUT_TABLE = "SYNTH_MART.mart_credit_exposure"


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    """Asserts that a DataFrame has at least one row.

    Args:
        df (DataFrame): Frame to check.
        tbl_nm (str): Name used in the error message.

    Returns:
        None
    """
    assert len(df.take(1)) > 0, f"{tbl_nm} is empty"


def band_expression() -> str:
    """Builds the CASE expression for risk_band from RISK_BANDS.

    Returns:
        str: SQL CASE expression.
    """
    whens = []
    for band, min_score, max_util in RISK_BANDS[:-1]:
        whens.append(
            "WHEN bureau_score >= %d AND util_calc <= %.2f AND dpd_max < %d THEN '%s'"
            % (min_score, max_util, DPD_HIGH, band)
        )
    return "CASE " + " ".join(whens) + " ELSE '" + RISK_BANDS[-1][0] + "' END"


def exposure_frame(spark: SparkSession, period: str) -> DF:
    """Reads credit features for a period and computes exposure and utilisation.

    Args:
        spark (SparkSession): Active session.
        period (str): yyyymm.

    Returns:
        DataFrame: One row per customer.
    """
    df = spark.sql(f"""
        WITH c AS (
            SELECT cust_id,
                   coalesce(bureau_score, 0) AS bureau_score,
                   coalesce(dpd_max, 0) AS dpd_max,
                   coalesce(loan_bal, 0) AS loan_bal,
                   coalesce(card_bal, 0) AS card_bal,
                   coalesce(credit_limit, 0) AS credit_limit
            FROM SYNTH_FEATURES.ftr_credit_monthly
            WHERE period = '{period}'
        )
        SELECT cust_id, bureau_score, dpd_max,
               CAST(loan_bal + card_bal + greatest(credit_limit - card_bal, 0) * {CCF_UNDRAWN} AS DECIMAL(20,2))
                   AS total_exposure,
               CAST(CASE WHEN credit_limit > 0 THEN card_bal / credit_limit ELSE 0 END AS FLOAT) AS util_calc
        FROM c
    """)
    return df


def attach_rm(spark: SparkSession, df: DF, period: str) -> DF:
    rm = spark.sql(
        "SELECT cust_id, max(a_user_id) AS a_user_id FROM SYNTH_STAGE.stg_rm_portfolio "
        "WHERE is_primary = 1 AND snapshot_month = '" + period + "' GROUP BY cust_id"
    )
    return df.join(rm, "cust_id", "left")


def band_mix(out: DF) -> None:
    """Prints the risk band mix with average exposure.

    Args:
        out (DataFrame): Final exposure frame.

    Returns:
        None
    """
    (out.groupBy("risk_band")
     .agg(F.count("*").alias("n"), F.round(F.avg("total_exposure"), 2).alias("avg_exposure"),
          F.round(F.avg("utilization_pct"), 3).alias("avg_util"))
     .orderBy("risk_band").show(10, False))


def over_limit(out: DF) -> int:
    # utilisation above 1 = card over limit, valid but worth a look
    n = out.where(F.col("utilization_pct") > 1.0).count()
    print("over-limit customers:", n)
    return n


def main(spark: SparkSession, period: str = None):
    period = period or period_from_date(get_most_recent_business_date(spark))
    print("credit exposure period", period)

    exp = exposure_frame(spark, period).cache()
    checking_dataframe_values(exp, "ftr_credit_monthly " + period)

    out = (exp.withColumn("risk_band", F.expr(band_expression()))
           .withColumnRenamed("util_calc", "utilization_pct")
           .withColumn("period", F.lit(period)))
    out = attach_rm(spark, out, period)

    # zero exposure customers are deposit-only, drop them
    out = out.where(F.col("total_exposure") > 0)
    print(out.count())
    # out.groupBy("risk_band").count().show()

    band_mix(out)
    over_limit(out)

    write_hive_table_from_schema(spark, out, OUT_TABLE, mode="overwrite")
    exp.unpersist()
    return out


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=60, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
