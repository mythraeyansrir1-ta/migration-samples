import os, copy, time
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_CUSTOMER_SUMMARY,
    IQ_CUSTOMER_SUMMARY_COLS,
    IQ_TABLE_MAP,
    MIN_ROWS,
    HOME_PATH,
    IQ_DECIMALS,
)
from synthmart.iq_pipelines.iq_utils import null_rate_check, schema_check, duplicate_key_check, select_iq_cols
from synthmart.iq_pipelines.iq_utils import decimal_overflow_check, log_load


# Loads SYNTH_MART customer summary (built by build_customer_summary) into IQ.


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


def min_rows_check(df: DF, iq_table: str) -> int:
    n = df.count()
    floor = MIN_ROWS.get(iq_table, 1)
    print(iq_table, "rows:", n, "floor:", floor)
    assert n >= floor, f"{iq_table} has {n} rows, expected at least {floor}"
    return n


def latest_business_date(spark: SparkSession) -> str:
    # newest partition of the summary
    row = spark.sql(f"SELECT max(business_date) AS bd FROM {MART_CUSTOMER_SUMMARY}").first()
    return row["bd"]


def score_sanity(df: DF) -> None:
    # attrition scores are probabilities
    bad = df.where((F.col("attrition_score") < 0) | (F.col("attrition_score") > 1)).count()
    assert bad == 0, f"{bad} attrition scores outside [0,1]"


def segment_mix_check(df: DF, max_unknown_share: float = 0.01) -> dict:
    """Checks the segment mix of the extract.

    Args:
        df (DataFrame): Customer summary extract.
        max_unknown_share (float): Allowed share of customers outside COMM/CONS.

    Returns:
        dict: segment -> customer count.
    """
    rows = df.groupBy("segment_cd").count().take(20)
    mix = {r["segment_cd"]: r["count"] for r in rows}
    total = float(sum(mix.values())) or 1.0
    other = sum(v for k, v in mix.items() if k not in ("COMM", "CONS"))
    print("segment mix:", mix)
    if other / total > max_unknown_share:
        print("WARNING: %.2f%% of customers outside COMM/CONS" % (100 * other / total))
    return mix


# ---- the template version this job started from ----
# def main(spark):
#     home_path = "/home/workbench"
#     environment = os.getenv("SQL_ENVIRONMENT", "dev")
#     df = (spark.sql("SELECT * FROM SYNTH_MART.mart_customer_summary")
#         .withColumnRenamed("a_user_id", "CBM")
#         .drop("business_date").distinct()
#     )
#     checking_dataframe_values(df, "SYNTH_MART.mart_customer_summary")
#     write_data_to_db_env(df, "IQ_CustomerSummary", environment, home_path)
#     execute_stored_proc_env("usp_IQ_CustomerSummary_Merge", environment, home_path)


def main(spark: SparkSession, business_date: str = None):
    home_path = HOME_PATH
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_CUSTOMER_SUMMARY]

    business_date = business_date or latest_business_date(spark)
    print("customer summary business_date:", business_date)

    df = (
        spark.table(MART_CUSTOMER_SUMMARY)
        .where(F.col("business_date") == business_date)
        .withColumnRenamed("a_user_id", "CBM")
        .distinct()
    )

    # Creating the IQ shaped frame
    df = df.withColumn("attrition_score", F.round("attrition_score", 6))
    df = df.withColumn("total_bal", F.col("total_bal").cast("decimal(18,2)"))
    # df = df.where(F.col("CBM").isNotNull())    # app wants unassigned customers too (SM-455)

    checking_dataframe_values(df, MART_CUSTOMER_SUMMARY)
    schema_check(df, IQ_CUSTOMER_SUMMARY_COLS, iq_table)
    null_rate_check(df, ["segment_cd", "total_bal"], iq_table)
    score_sanity(df)
    assert duplicate_key_check(df, iq_table) == 0
    min_rows_check(df, iq_table)
    segment_mix_check(df)
    overflow = decimal_overflow_check(df, IQ_DECIMALS, iq_table)
    assert not any(overflow.values()), "decimal overflow in customer summary"

    out = select_iq_cols(df, IQ_CUSTOMER_SUMMARY_COLS)
    t0 = time.time()
    write_data_to_db_env(out, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[business_date])
    secs = time.time() - t0
    print("loaded", iq_table, "in %.1fs" % secs)
    log_load(iq_table, out.count(), secs)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
