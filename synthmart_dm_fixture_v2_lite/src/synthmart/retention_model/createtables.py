import os
import datetime

import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from hive_apply import apply_hive
from hive_apply.orchestrator import get_datalake_env
from lakeio.config import get_schema
from lakeio.IO import write_hive_table_from_schema

schema_pkg = "synthmart.retention_model"


# Copies today's partition of the final table into the daily copy table read by the CRM extract.
def main():
    schema_config = get_schema(schema_pkg, "scoreschema.yml")
    env = get_datalake_env(return_test_as_dr=True)
    apply_hive(schema_config, env)

    spark = generate_spark_instance(total_memory=100, total_vcpu=5)

    df = spark.sql("select * from synth_mart.cust_retention_scoring")
    df = df.filter(F.col("business_date") == F.current_date().cast("string"))

    print("rows for today:", df.count())

    write_hive_table_from_schema(df, 'synth_mart', 'cust_retention_score', schema_config, "overwrite")

    print("synth_mart.cust_retention_score refreshed from synth_mart.cust_retention_scoring for",
          datetime.date.today().strftime("%Y-%m-%d"))


# older version, copied whatever the newest partition was (picked up stale runs on non-scoring days)
# def main_v1():
#     spark = generate_spark_instance(total_memory=100, total_vcpu=5)
#     copy_last_partition(spark, "synth_mart.cust_retention_scoring", "synth_mart.cust_retention_score")


if __name__ == "__main__":
    main()
