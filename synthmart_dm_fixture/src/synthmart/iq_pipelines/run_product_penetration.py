import os
import sys

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import IQ_PENETRATION_COLS, IQ_PENETRATION_SCHEMA


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, f"No values found in {tbl_nm}"


# Product penetration by region -> IQ_ProductPenetration
# small table (regions x product families), monthly
#
# NOTE: period is passed by run_all_iq; the default is only for manual runs


def penetration_range_check(df: DF) -> None:
    # penetration is a share, 0..1
    bad = df.where((F.col("penetration_pct") < 0) | (F.col("penetration_pct") > 1)).count()
    print("penetration rows out of range:", bad)
    assert bad == 0


def region_family_grid(df: DF) -> None:
    # regions down, product families across, for eyeballing gaps
    (df.groupBy("region_cd").pivot("product_family")
     .agg(F.round(F.max("penetration_pct"), 3))
     .orderBy("region_cd")
     .show(50, False))


# old periods loaded by hand during the pilot
# for p in ["202501", "202502", "202503"]:
#     main(spark, p)


def main(spark: SparkSession, period: str = "202507"):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")

    # Creating variables
    df = (spark.sql(f"SELECT * FROM SYNTH_MART.mart_product_penetration WHERE period = '{period}'")
        .distinct()
    )
    checking_dataframe_values(df, "mart_product_penetration")

    # cast to the IQ schema (penetration_pct is a float column on the SQL Server side)
    df = df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in IQ_PENETRATION_SCHEMA.fields])
    df = df.select(*IQ_PENETRATION_COLS)
    penetration_range_check(df)
    region_family_grid(df)

    # print(df.orderBy("region_cd", "product_family").show(100, False))

    write_data_to_db_env(df, "IQ_ProductPenetration", environment, home_path)
    execute_stored_proc_env("usp_IQ_ProductPenetration_Merge", environment, home_path)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=1)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else "202507")
    spark.stop()
