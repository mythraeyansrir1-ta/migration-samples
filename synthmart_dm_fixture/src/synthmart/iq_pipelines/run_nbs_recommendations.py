import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import (
    MART_NBS_RECOMMENDATIONS,
    IQ_NBS_COLS,
    IQ_TABLE_MAP,
)
from synthmart.iq_pipelines.iq_utils import rename_rm, duplicate_key_check


# Next best solution -> IQ_NextBestSolution
#
# reason_cd in the mart can hold several codes separated by ';' (e.g. 'R01;R07').
# IQ wants one primary reason per recommendation, so we explode, rank the codes
# by REASON_PRIORITY and keep the best one. Max 3 recommendations per customer.

# Creating variables
MAX_RECS = 3
MIN_PROPENSITY = 0.05
REASON_PRIORITY = {
    "R01": 1,   # balance growth
    "R03": 2,   # life event
    "R07": 3,   # competitor product detected
    "R02": 4,   # product gap vs peers
    "R09": 5,   # rate sensitivity
}
# R05 / R06 retired with the 2025 model, map to generic
DEFAULT_REASON_RANK = 9


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    assert len(df.take(1)) > 0, f"No values found in {tbl_nm}"


def latest_run(spark: SparkSession) -> str:
    return spark.table(MART_NBS_RECOMMENDATIONS).agg(F.max("run_date").alias("rd")).first()["rd"]


def explode_reasons(spark: SparkSession, run_date: str) -> DF:
    df = spark.sql(f"""
        SELECT cust_id, a_user_id, rec_rank, product_family, propensity, trim(reason) AS reason, run_date
        FROM SYNTH_MART.mart_nbs_recommendations
        LATERAL VIEW OUTER explode(split(reason_cd, ';')) rr AS reason
        WHERE run_date = '{run_date}'
          AND propensity >= {MIN_PROPENSITY}
    """)
    return df


def pick_primary_reason(df: DF) -> DF:
    prio = F.create_map(*[x for k, v in REASON_PRIORITY.items() for x in (F.lit(k), F.lit(v))])
    df = df.withColumn("reason_rank", F.coalesce(prio[F.col("reason")], F.lit(DEFAULT_REASON_RANK)))
    w = Window.partitionBy("cust_id", "product_family").orderBy("reason_rank", "reason")
    df = (
        df.withColumn("rn", F.row_number().over(w))
        .where("rn = 1")
        .withColumnRenamed("reason", "reason_cd")
        .drop("rn", "reason_rank")
    )
    return df


def rerank(df: DF) -> DF:
    # products the customer already holds were filtered upstream; re-number after the propensity floor
    w = Window.partitionBy("cust_id").orderBy(F.col("propensity").desc(), "product_family")
    df = (
        df.withColumn("rec_rank", F.row_number().over(w))
        .where(F.col("rec_rank") <= MAX_RECS)
    )
    return df


def reason_mix(df: DF) -> None:
    # how often each reason is the primary one, printed for the model owners
    mix = df.groupBy("reason_cd").count().orderBy(F.col("count").desc())
    mix.show(20, False)


def family_mix(df: DF) -> None:
    # recommended product families by rank, the product owners watch for one family taking over
    (df.groupBy("rec_rank", "product_family").count()
     .orderBy("rec_rank", F.col("count").desc())
     .show(40, False))


def propensity_floor_report(spark: SparkSession, run_date: str) -> None:
    # how many recs the floor removes
    raw = spark.table(MART_NBS_RECOMMENDATIONS).where(F.col("run_date") == run_date)
    total = raw.count()
    below = raw.where(F.col("propensity") < MIN_PROPENSITY).count()
    print("recs below floor %.2f: %s of %s" % (MIN_PROPENSITY, below, total))


# def legacy_reason(df):
#     # pre-2025 IQ took the first code in the list
#     return df.withColumn("reason_cd", F.split("reason_cd", ";")[0])


def main(spark: SparkSession, run_date: str = None):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_NBS_RECOMMENDATIONS]

    run_date = run_date or latest_run(spark)
    print("nbs run_date:", run_date)

    exploded = explode_reasons(spark, run_date).cache()
    print("exploded rows:", exploded.count())

    df = rerank(pick_primary_reason(exploded))
    df = rename_rm(df).dropDuplicates(["cust_id", "rec_rank"])

    checking_dataframe_values(df, MART_NBS_RECOMMENDATIONS)
    dups = duplicate_key_check(df, iq_table)
    assert dups == 0

    # customers with fewer than MAX_RECS after the floor are fine, but log how many
    per_cust = df.groupBy("cust_id").count()
    short = per_cust.where(F.col("count") < MAX_RECS).count()
    print("customers with fewer than", MAX_RECS, "recs:", short)
    reason_mix(df)
    family_mix(df)
    propensity_floor_report(spark, run_date)

    # print(df.where("CBM is null").count())

    df = df.select(*IQ_NBS_COLS)
    write_data_to_db_env(df, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[run_date])
    exploded.unpersist()


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=120, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
