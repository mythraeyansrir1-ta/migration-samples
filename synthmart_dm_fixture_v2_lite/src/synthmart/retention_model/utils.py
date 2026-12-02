"""Helpers shared by the retention builders: month windows, snapshot dates, ID decryption, imputation,
column-name casing and the Oracle reader.

(These were the Utils/ package in the full repo: monthsix_four.py, maximum_date.py, decrypt.py, Impute.py,
change_lowercase.py and Spark_oracle.py.)
"""
import os
import time
import datetime
import calendar

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

from lakeio.vault import get_secret

# Oracle customer mirror (CUSTSVC). Same tables as synth_core.customer / customer_account / account / product_hier
ORACLE_URL = "jdbc:oracle:thin:@//ora-cust-prod.synthcorp.invalid:1521/CUSTSVC"
ORACLE_USER = "SVC_SYNTH_RETAIN"
# DR copy, used during the 2024 failover test
# ORACLE_URL = "jdbc:oracle:thin:@//ora-cust-dr.synthcorp.invalid:1521/CUSTSVC"


# ----------------------------------------------------------------------------------------------------------------
# month windows
# ----------------------------------------------------------------------------------------------------------------
def _month_end(d):
    return datetime.date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def _add_months(d, n):
    # first-of-month arithmetic only (d is always day 1 here)
    m = d.month - 1 + n
    return datetime.date(d.year + m // 12, m % 12 + 1, 1)


def monthsix_four(date, prefix):
    """Last 6 month-end dates before the run month plus 4 forward month-ends (run month first).

    Args:
        date (str): run date yyyy-mm-dd
        prefix (str): e.g. "rev_"

    Returns:
        dict: {month_end: prefix + index}, sorted ascending, rev_1 = oldest, rev_6 = most recent complete month,
              rev_7..rev_10 = forward months (training label only, never used by the scoring run)
    """
    run = datetime.datetime.strptime(str(date)[:10], "%Y-%m-%d").date()
    first = run.replace(day=1)
    dates = []
    for i in range(1, 7):
        dates.append(_month_end(_add_months(first, -i)).strftime("%Y-%m-%d"))
    for i in range(0, 4):
        dates.append(_month_end(_add_months(first, i)).strftime("%Y-%m-%d"))
    dates.sort()
    months_back = {}
    counter = 1
    for d in dates:
        months_back[d] = prefix + str(counter)
        counter += 1
    return months_back


def monthsix(date, flag):
    """12 boundaries for the last 6 complete months: first day / last day of each month, ascending.

    index 0 = first day of the oldest month, 1 = its last day, ... 10 = first day of the most recent complete
    month, 11 = its last day. Callers use tw_mon = list(monthsix(var, "none").keys()).

    Args:
        date (str): run date yyyy-mm-dd
        flag (str): value stored against every boundary ("none" everywhere in this repo)

    Returns:
        dict
    """
    run = datetime.datetime.strptime(str(date)[:10], "%Y-%m-%d").date()
    first = run.replace(day=1)
    tw = []
    for i in range(1, 7):
        prev_end = _add_months(first, -(i - 1)) - datetime.timedelta(days=1)
        tw.append(prev_end.strftime("%Y-%m-%d"))
        tw.append(prev_end.replace(day=1).strftime("%Y-%m-%d"))

    tw.sort()
    result = {}
    for d in tw:
        result[d] = flag
    return result


def txn_months(tw_mon):
    """txn_month partition values (yyyyMM) covered by the 12 boundaries of monthsix."""
    return sorted({d[:4] + d[5:7] for d in tw_mon})


# ----------------------------------------------------------------------------------------------------------------
# snapshot dates (mainframe reference files land with an ods_business_dt partition)
# ----------------------------------------------------------------------------------------------------------------
def _run_with_retry(spark, query, retries=3):
    # the metastore on the edge cluster drops connections under load; retry socket timeouts only
    for attempt in range(1, retries + 1):
        try:
            return spark.sql(query).collect()[0][0]
        except Exception as e:
            if "SocketTimeoutException" in str(e) and attempt < retries:
                print("SocketTimeoutException, retry " + str(attempt) + " in " + str(30 * attempt) + " seconds")
                time.sleep(30 * attempt)
            else:
                raise


def recent_date(table, datestring, samedayinc="<="):
    """Most recent ods_business_dt of a snapshot table on or before datestring (looks back 10 days, then 20, ...)."""
    spark = SparkSession.builder.getOrCreate()
    i = 10
    max_business_date = None
    while max_business_date is None:
        query = f"""select max(ods_business_dt) as max_dt from (select max(ods_business_dt) as ods_business_dt from {table}
                    where ods_business_dt >= date_sub('{datestring}', {i}) and ods_business_dt {samedayinc} '{datestring}') t"""
        max_business_date = _run_with_retry(spark, query)
        datestring = (datetime.datetime.strptime(str(datestring)[:10], "%Y-%m-%d")
                      - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
        i += 10
        if i == 60:
            break
    return max_business_date


def max_date(table):
    spark = SparkSession.builder.getOrCreate()
    return spark.sql(f"select max(ods_business_dt) from {table}").collect()[0][0]


def grab_max_partition(spark, table, col="business_date"):
    """Latest partition value from SHOW PARTITIONS (cheaper than max() on the big tables)."""
    parts = spark.sql(f"show partitions {table}").collect()
    values = []
    for p in parts:
        for kv in p[0].split("/"):
            if kv.startswith(col + "="):
                values.append(kv.split("=", 1)[1])
    return max(values) if values else None


# ----------------------------------------------------------------------------------------------------------------
# ID decryption through the Hive UDF default.decrypt (permanent function in the metastore, jar on HDFS:
# create function default.decrypt as 'com.synthcorp.hive.udf.Decrypt' using jar 'hdfs://synthns/user/hive/udfs/synth-crypto-udf-1.4.jar')
# ----------------------------------------------------------------------------------------------------------------
def decrypt(df, cols):
    """Decrypts the given id columns in place (same column names, same column order).

    Args:
        df (DataFrame): frame holding encrypted ids
        cols (list): columns to decrypt, e.g. ["ar_unq_id_in_src_sys"]

    Returns:
        DataFrame
    """
    exprs = []
    for c in df.columns:
        if c in cols:
            exprs.append("default.decrypt(" + c + ") as " + c)
        else:
            exprs.append("`" + c + "`")

    # print(exprs)
    df = df.selectExpr(*exprs)

    return df


# ----------------------------------------------------------------------------------------------------------------
# imputation / casing
# ----------------------------------------------------------------------------------------------------------------
def impute(df):
    """
    Imputes nulls by data type: string -> unknown, int -> 0, decimal or double -> 0

    NOTE: the three typed slices are re-joined on monotonically_increasing_id, which is only stable while the
    three selects keep the same partitioning as df (they do today: no shuffle between them).
    """
    string_cols = [c for c, t in df.dtypes if t == "string"]
    num_cols = [c for c, t in df.dtypes if t.startswith("decimal") or t == "double"]
    int_cols = [c for c, t in df.dtypes if "int" in t]

    df_str = df.select(string_cols).na.fill("unknown")
    df_num = df.select(num_cols).na.fill(0)
    df_int = df.select(int_cols).na.fill(0)

    df_str = df_str.withColumn("id", F.monotonically_increasing_id())
    df_num = df_num.withColumn("id", F.monotonically_increasing_id())
    df_int = df_int.withColumn("id", F.monotonically_increasing_id())

    df = df_str.join(df_num, "id", "outer")
    df = df.join(df_int, "id", "outer").drop("id")

    return df


# older version, one select per type with fillna on the whole frame
# def impute(df):
#     df = df.fillna("unknown")
#     df = df.fillna(-999)
#     return df


def to_lowercase_cols(df):
    # Oracle returns upper case column names
    for c in df.columns:
        df = df.withColumnRenamed(c, c.lower())
    return df


def changecase(df):
    """Lowercases every column name in one select."""
    df = df.select([F.col(c).alias(c.lower()) for c in df.columns])
    return df


# ----------------------------------------------------------------------------------------------------------------
# Oracle
# ----------------------------------------------------------------------------------------------------------------
def get_oracle_reader(spark):
    """Returns a DataFrameReader pointed at the Oracle mirror. Callers add option("dbtable", "( SELECT ... ) alias_q").

    Args:
        spark (SparkSession): active session

    Returns:
        DataFrameReader
    """
    username = os.getenv("USERNAME", ORACLE_USER)
    dl_environment = os.getenv("DL_ENVIRONMENT", "dev")
    password = get_secret(username, folder="ora", dl_environment=dl_environment,
                          api_key_env_variable="WORKBENCH_VAULT_KEY")

    reader = spark.read.format("jdbc") \
        .option("url", ORACLE_URL) \
        .option("driver", "oracle.jdbc.OracleDriver") \
        .option("user", username) \
        .option("password", password) \
        .option("fetchsize", "10000")

    return reader


if __name__ == "__main__":
    print(monthsix_four("2025-07-31", "rev_"))
    print(list(monthsix("2025-07-31", "none").keys()))
