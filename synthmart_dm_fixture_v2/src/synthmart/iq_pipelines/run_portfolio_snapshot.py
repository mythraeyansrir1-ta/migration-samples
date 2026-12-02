import os
import time

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import IQ_PORTFOLIO_SNAPSHOT_COLS


# Loads the RM portfolio snapshot into IQ_PortfolioSnapshot.
# Snapshot is rebuilt every day by build_portfolio_snapshot; IQ only keeps the newest one,
# the merge proc truncates the target before inserting.


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


# def checking_totals(df, tbl_nm):
#     tot = df.agg(F.sum("total_bal")).first()[0]
#     print(tbl_nm, "total balance", tot)
#     assert tot is not None and tot > 0


# ---- first version, loaded every snapshot ever built (IQ table grew to 40M rows) ----
# def main(spark):
#     home_path = "/home/workbench"
#     environment = os.getenv("SQL_ENVIRONMENT", "dev")
#     df = spark.table("SYNTH_MART.mart_portfolio_snapshot").withColumnRenamed("a_user_id", "CBM")
#     checking_dataframe_values(df, "SYNTH_MART.mart_portfolio_snapshot")
#     write_data_to_db_env(df, "IQ_PortfolioSnapshot", environment, home_path, mode="append")
#     execute_stored_proc_env("usp_IQ_PortfolioSnapshot_Merge", environment, home_path)


def main(spark: SparkSession):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")

    # Creating variables
    df = (spark.sql("SELECT * FROM SYNTH_MART.mart_portfolio_snapshot")
        .withColumnRenamed("a_user_id", "CBM")
    )

    # only the newest snapshot goes to IQ
    max_bd = df.agg(F.max("business_date").alias("bd")).first()["bd"]
    print("max business_date:", max_bd)
    df = df.where(F.col("business_date") == max_bd).distinct()

    checking_dataframe_values(df, "SYNTH_MART.mart_portfolio_snapshot")

    # RM ids are upper case in the app
    df = df.withColumn("CBM", F.upper(F.trim(F.col("CBM"))))
    print("rows to load:", df.count())

    # print(df.where(F.col("region_cd") == "ALL").count())
    # print(df.where(F.col("CBM") == "ALL").count())

    df = df.select(*IQ_PORTFOLIO_SNAPSHOT_COLS).repartition(4)
    write_data_to_db_env(df, "IQ_PortfolioSnapshot", environment, home_path)
    execute_stored_proc_env("usp_IQ_PortfolioSnapshot_Merge", environment, home_path)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=1)
    main(spark)
    spark.stop()
