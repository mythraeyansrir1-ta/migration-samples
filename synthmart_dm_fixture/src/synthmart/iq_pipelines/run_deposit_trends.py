import os, sys, time

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_sql_server_properties,
    get_most_recent_business_date,
    SQL_SERVER_DRIVER,
)
from synthmart.iq_pipelines.schema_constants import MART_DEPOSIT_TRENDS, IQ_DEPOSIT_TRENDS_COLS, IQ_TABLE_MAP, IQ_DECIMALS
from synthmart.iq_pipelines.iq_utils import decimal_overflow_check, log_load


# Deposit trends -> IQ_DepositTrends (delta load)
# Only customers whose trend changed since the last load are sent; the merge proc
# upserts on cust_id. Full reload: pass FULL as the second argument.


def current_iq_rows(spark: SparkSession, environment: str, home_path: str) -> DF:
    # what IQ has today, read straight from SQL Server
    url, props = get_sql_server_properties(environment, home_path)
    return (
        spark.read.format("jdbc")
        .option("url", url)
        .option("driver", SQL_SERVER_DRIVER)
        .option("dbtable", "(SELECT cust_id, trend_flag, bal_change_90d FROM dbo.IQ_DepositTrends) t")
        .option("user", props["user"])
        .option("password", props["password"])
        .option("fetchsize", "20000")
        .load()
    )


def ranked_trends(spark: SparkSession, business_date: str) -> DF:
    df = spark.sql(f"""
        SELECT cust_id, a_user_id AS CBM, bal_change_30d, bal_change_90d,
               upper(coalesce(trend_flag, 'FLAT')) AS trend_flag, business_date
        FROM SYNTH_MART.mart_deposit_trends
        WHERE business_date = '{business_date}'
    """)
    # rank inside each trend so IQ can show "top decliners" per RM
    w = Window.partitionBy("CBM", "trend_flag").orderBy(F.col("bal_change_90d").asc())
    return df.withColumn("trend_rank", F.row_number().over(w))


def delta_only(new: DF, old: DF) -> DF:
    # anti-join: drop rows identical to what IQ already has
    old = old.select("cust_id", F.col("trend_flag").alias("old_flag"),
                     F.col("bal_change_90d").alias("old_90d"))
    unchanged = (
        new.join(old, "cust_id", "inner")
        .where((F.col("trend_flag") == F.col("old_flag"))
               & (F.abs(F.col("bal_change_90d") - F.col("old_90d")) < 1.0))
        .select("cust_id")
    )
    return new.join(unchanged, "cust_id", "left_anti")


def row_count_guard(df: DF, full: bool) -> None:
    n = df.count()
    print("rows to load:", n, "(full)" if full else "(delta)")
    if full:
        assert n > 0, "full deposit trends load is empty"


def trend_mix(df: DF) -> None:
    # UP / DOWN / FLAT counts and the average 90 day change for each
    (df.groupBy("trend_flag")
     .agg(F.count("*").alias("n"), F.round(F.avg("bal_change_90d"), 2).alias("avg_90d"))
     .orderBy("trend_flag")
     .show(10, False))


# def full_reload_dates():
#     return ["2025-03-31", "2025-04-30"]   # reloads after the trend rule change


def main(spark: SparkSession, business_date: str = None, full: bool = False):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_DEPOSIT_TRENDS]

    business_date = business_date or get_most_recent_business_date(spark)
    new = ranked_trends(spark, business_date)

    if not full:
        try:
            old = current_iq_rows(spark, environment, home_path)
            new = delta_only(new, old)
        except Exception as e:
            # first load in a new environment, table not there yet
            print("could not read current IQ rows, doing a full load:", str(e)[:200])
            full = True

    row_count_guard(new, full)
    trend_mix(new)
    decimal_overflow_check(new, IQ_DECIMALS, iq_table)
    mode = "overwrite" if full else "append"

    t0 = time.time()
    write_data_to_db_env(new.select(*IQ_DEPOSIT_TRENDS_COLS), iq_table, environment, home_path, mode=mode)
    execute_stored_proc_env(proc, environment, home_path, params=[business_date, int(full)])
    print("deposit trends load took %.1fs" % (time.time() - t0))
    log_load(iq_table, -1, time.time() - t0)


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=2)
    bd = sys.argv[1] if len(sys.argv) > 1 else None
    full = len(sys.argv) > 2 and sys.argv[2].upper() == "FULL"
    main(spark, bd, full)
    spark.stop()
