import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_most_recent_business_date,
)
from synthmart.iq_pipelines.schema_constants import MART_RM_BOOK, IQ_RM_BOOK_COLS, IQ_TABLE_MAP, MIN_ROWS
from synthmart.iq_pipelines.udf_registration import register_udfs, mask_expr, should_mask
from synthmart.iq_pipelines.iq_utils import duplicate_key_check


# RM book -> IQ_RMBook. In dev the customer ids are masked with the Hive UDF.

# Creating variables
TOP_N_PRINT = 10
# BOOK_DATES = ["2025-05-30", "2025-06-30"]   # reload after the crediting fix


def book_threshold_check(df: DF, iq_table: str) -> None:
    # row-count floor plus a sanity check that PRI rows carry balance
    n = df.count()
    assert n >= MIN_ROWS.get(iq_table, 1), f"{iq_table} only has {n} rows"
    pri_bal = df.where(F.col("rm_role_cd") == "PRI").agg(F.sum("book_bal").alias("b")).first()["b"]
    print("rows", n, "PRI balance", pri_bal)
    assert pri_bal is not None and pri_bal > 0, "no PRI balance on the book"


def print_top_books(df: DF) -> None:
    top = (df.groupBy("CBM").agg(F.sum("book_bal").alias("bal"), F.count("cust_id").alias("cust"))
           .orderBy(F.col("bal").desc()).limit(TOP_N_PRINT))
    top.show(TOP_N_PRINT, False)


def role_mix(df: DF) -> None:
    # rows per role, quick eyeball that TM/SPEC rows are still coming through
    df.groupBy("rm_role_cd").agg(F.count("*").alias("rows"), F.sum("book_rev").alias("rev")) \
        .orderBy("rm_role_cd").show(10, False)


def unmasked_ids_check(df: DF, environment: str) -> int:
    # in dev every cust_id must contain the mask character
    if environment == "prod":
        return 0
    leaked = df.where(~F.col("cust_id").contains("*")).count()
    if leaked:
        print("WARNING: %s unmasked customer ids in a %s extract" % (leaked, environment))
    return leaked


def build_extract(spark: SparkSession, business_date: str, environment: str) -> DF:
    if should_mask(environment):
        register_udfs(spark, ["synth_mask_acct"])

    spark.table(MART_RM_BOOK).where(F.col("business_date") == business_date) \
        .createOrReplaceTempView("v_rm_book_today")

    # mask_expr returns either the raw column or synth_mask_acct(col)
    sql = """
        SELECT a_user_id AS CBM,
               {cust},
               rm_role_cd,
               CAST(book_bal AS DECIMAL(18,2)) AS book_bal,
               CAST(book_rev AS DECIMAL(18,2)) AS book_rev,
               business_date
        FROM v_rm_book_today
        WHERE book_bal != 0 OR book_rev != 0 OR rm_role_cd = 'PRI'
    """
    sql = sql.replace("{cust}", mask_expr("cust_id", environment))
    df = spark.sql(sql)
    return df


def main(spark: SparkSession, business_date: str = None):
    home_path = "/home/workbench"
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_TABLE_MAP[MART_RM_BOOK]

    business_date = business_date or get_most_recent_business_date(spark)
    print("rm book extract", business_date, environment)

    df = build_extract(spark, business_date, environment)

    book_threshold_check(df, iq_table)
    dups = duplicate_key_check(df, iq_table)
    if dups:
        # duplicates after masking mean two ids collided, drop them rather than fail the load
        df = df.dropDuplicates(["CBM", "cust_id", "rm_role_cd"])
    print_top_books(df)
    role_mix(df)
    if should_mask(environment):
        assert unmasked_ids_check(df, environment) == 0, "mask udf did not apply"

    df = df.select(*IQ_RM_BOOK_COLS)
    t0 = time.time()
    write_data_to_db_env(df, iq_table, environment, home_path)
    execute_stored_proc_env(proc, environment, home_path, params=[business_date])
    print("eeeee", iq_table, "%.1fs" % (time.time() - t0))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=2)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
