import os
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import MART_CHANNEL_PREF_COMMERCIAL, IQ_CHANNEL_COMM_COLS


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


# Commercial channel preference -> IQ_ChannelPrefCommercial
# Monthly table; the newest period is loaded and the merge proc replaces the old month.
#
# pref_channel values coming from the commercial model:
#   BRANCH, ONLINE, RM, WIRE_DESK, ACH_PORTAL
# The app maps them to icons itself, no translation needed here.


# def checking_pref_values(df, tbl_nm):
#     allowed = ["BRANCH", "ONLINE", "RM", "WIRE_DESK", "ACH_PORTAL"]
#     bad = df.where(~F.col("pref_channel").isin(allowed)).count()
#     print(tbl_nm, "unexpected channels:", bad)


# ---- old version read a fixed period ----
# def main(spark):
#     home_path = "/home/workbench"
#     environment = os.getenv("SQL_ENVIRONMENT", "dev")
#     df = spark.table(MART_CHANNEL_PREF_COMMERCIAL).where("period = '202503'")
#     df = df.withColumnRenamed("a_user_id", "CBM")
#     write_data_to_db_env(df, "IQ_ChannelPrefCommercial", environment, home_path)
#     execute_stored_proc_env("usp_IQ_ChannelPrefCommercial_Merge", environment, home_path)


def main(spark: SparkSession):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")

    # Creating variables
    period = spark.table(MART_CHANNEL_PREF_COMMERCIAL).agg(F.max("period").alias("p")).first()["p"]
    print("period:", period)

    df = (spark.table(MART_CHANNEL_PREF_COMMERCIAL)
        .where(F.col("period") == period)
        .withColumnRenamed("a_user_id", "CBM")
        .distinct()
    )
    checking_dataframe_values(df, MART_CHANNEL_PREF_COMMERCIAL)

    # one row per customer, keep the highest probability if the model wrote two
    before = df.count()
    df = df.orderBy(F.col("pref_prob").desc()).dropDuplicates(["cust_id"])
    print("rows before/after dedup:", before, df.count())

    df = df.withColumn("pref_prob", F.round("pref_prob", 4))

    df = df.select(*IQ_CHANNEL_COMM_COLS)
    write_data_to_db_env(df, "IQ_ChannelPrefCommercial", environment, home_path)
    execute_stored_proc_env("usp_IQ_ChannelPrefCommercial_Merge", environment, home_path)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=1)
    main(spark)
    spark.stop()
