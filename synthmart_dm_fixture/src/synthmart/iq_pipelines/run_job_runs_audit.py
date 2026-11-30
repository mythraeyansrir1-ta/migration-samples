import os
import datetime

from pyspark.sql import SparkSession

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import write_data_to_db_env, execute_stored_proc_env
from synthmart.iq_pipelines.schema_constants import AUD_JOB_RUNS, IQ_JOB_RUNS_COLS

# job run history for the IQ admin page, last 30 days, no checks (empty is fine)
DAYS_BACK = 30


# status codes written by monitoring.job_tracker:
#   S = started, C = completed, F = failed, R = rerun requested
# the admin page colours rows by status_cd, nothing to translate here

# TODO: once the admin page supports paging, send 90 days
# DAYS_BACK = 90


# def failed_only(df):
#     return df.where("status_cd = 'F'")


# def long_runners(df, minutes=120):
#     return df.where((F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) > minutes * 60)


def main(spark: SparkSession, days_back: int = DAYS_BACK):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    since = (datetime.date.today() - datetime.timedelta(days=days_back)).strftime("%Y-%m-%d")
    print("job runs since", since)

    df = spark.sql(
        "SELECT job_nm, run_id, start_ts, end_ts, status_cd, row_cnt, business_date FROM "
        + AUD_JOB_RUNS + " WHERE business_date >= '" + since + "'"
    )
    df = df.select(*IQ_JOB_RUNS_COLS)

    # print(df.groupBy("status_cd").count().show())
    # print(df.where("status_cd = 'F'").orderBy("start_ts").show(50, False))

    write_data_to_db_env(df, "IQ_JobRuns", environment, home_path)
    execute_stored_proc_env("usp_IQ_JobRuns_Merge", environment, home_path)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=10, total_vcpu=1)
    main(spark)
    spark.stop()
