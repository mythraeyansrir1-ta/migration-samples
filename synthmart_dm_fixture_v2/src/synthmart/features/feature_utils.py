"""Shared helpers for the feature builders.

Most of these were copied out of the old notebooks when the builders were turned into jobs.
"""
import os, copy, time
import functools

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import Window
import pyspark.sql.functions as F
from pyspark.sql.types import DecimalType, DoubleType, StringType

from synthmart.features import feature_config as cfg


def build_parquet_path(data_mart_name, area, run_date, period):
    """Builds the HDFS parquet location for a feature area.

    Args:
        data_mart_name (str): Data mart name, normally SYNTH_MART.
        area (str): Area folder such as CREDIT or C360.
        run_date (str): Run date yyyy-mm-dd.
        period (str): Period yyyymm.

    Returns:
        str: e.g. /tables/SYNTH_MART/CREDIT/FD_CREDIT_2025-07-27/202507.parquet
    """
    path = "/tables/" + str(data_mart_name) + "/" + str(area) + "/FD_" + str(area) + "_" + str(run_date) + "/" + str(period) + ".parquet"
    return path


def prior_periods(period, n):
    # newest first, includes the given period
    y, m = int(period[:4]), int(period[4:6])
    out = []
    for _ in range(n):
        out.append("%04d%02d" % (y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    return out


def period_in_list_sql(periods):
    return "(" + ",".join("'" + p + "'" for p in periods) + ")"


def set_feature_conf(spark: SparkSession):
    # feature jobs shuffle a lot less than the stage loads
    spark.conf.set("spark.sql.shuffle.partitions", "400")


def rolling_sum(df: DF, col_name: str, months: int, key: str = "cust_id", order_col: str = "period") -> DF:
    # rows between (months - 1) preceding and current row, periods are yyyymm strings so ordering works
    w = Window.partitionBy(key).orderBy(order_col).rowsBetween(-(months - 1), 0)
    return df.withColumn(col_name + "_" + str(months) + "m", F.sum(F.col(col_name)).over(w))


def rolling_avg(df: DF, col_name: str, months: int, key: str = "cust_id", order_col: str = "period") -> DF:
    w = Window.partitionBy(key).orderBy(order_col).rowsBetween(-(months - 1), 0)
    return df.withColumn(col_name + "_avg" + str(months) + "m", F.avg(F.col(col_name)).over(w))


def lag_ratio(df: DF, col_name: str, lag: int = 1, key: str = "cust_id", order_col: str = "period") -> DF:
    w = Window.partitionBy(key).orderBy(order_col)
    prev = F.lag(F.col(col_name), lag).over(w)
    return df.withColumn(
        col_name + "_chg" + str(lag),
        F.when(prev.isNull() | (prev == 0), F.lit(None)).otherwise((F.col(col_name) - prev) / F.abs(prev)),
    )


def slope_over_window(df: DF, col_name: str, months: int, key: str = "cust_id", order_col: str = "period") -> DF:
    """Least-squares slope of col_name against a month index over the last `months` rows."""
    w_idx = Window.partitionBy(key).orderBy(order_col)
    w = Window.partitionBy(key).orderBy(order_col).rowsBetween(-(months - 1), 0)
    df = df.withColumn("_t", F.row_number().over(w_idx).cast(DoubleType()))
    df = (
        df.withColumn("_n", F.count(F.col(col_name)).over(w))
        .withColumn("_sx", F.sum("_t").over(w))
        .withColumn("_sy", F.sum(F.col(col_name)).over(w))
        .withColumn("_sxy", F.sum(F.col("_t") * F.col(col_name)).over(w))
        .withColumn("_sxx", F.sum(F.col("_t") * F.col("_t")).over(w))
    )
    denom = F.col("_n") * F.col("_sxx") - F.col("_sx") * F.col("_sx")
    df = df.withColumn(
        col_name + "_slope",
        F.when(denom == 0, F.lit(0.0)).otherwise((F.col("_n") * F.col("_sxy") - F.col("_sx") * F.col("_sy")) / denom),
    )
    return df.drop("_t", "_n", "_sx", "_sy", "_sxy", "_sxx")


def fill_nulls(df: DF, num_fill=cfg.NULL_FILL_NUMERIC, str_fill=cfg.NULL_FILL_STRING, skip=("cust_id", "period")) -> DF:
    # Filling nulls by type, keys are left alone
    fills = {}
    for c, t in df.dtypes:
        if c in skip:
            continue
        if t.startswith("decimal") or t in ("int", "bigint", "smallint", "tinyint", "double", "float"):
            fills[c] = num_fill
        elif t == "string":
            fills[c] = str_fill
        elif isinstance(df.schema[c].dataType, DecimalType):
            # never hit, kept from the old version
            fills[c] = 0
    print("fill_nulls ->", len(fills), "columns")
    return df.fillna(fills)


def ensure_columns(df: DF, cols, default=None) -> DF:
    # adds any expected column that is missing so the schema writer does not fail
    for c in cols:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(default))
    return df


def rename_cols(df: DF, mapping: dict) -> DF:
    for old, new in mapping.items():
        if old in df.columns:
            df = df.withColumnRenamed(old, new)
    return df


def union_all(dfs):
    # older spark versions did not have unionByName(allowMissingColumns)
    return functools.reduce(lambda a, b: a.unionByName(b), dfs)


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    row = df.take(1)
    assert len(row) > 0, "no rows for " + tbl_nm
    print(tbl_nm, "ok")


def dedup_latest(df: DF, key: str, order_col: str) -> DF:
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def to_int_counts(df: DF, cols) -> DF:
    for c in cols:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)).cast("int"))
    return df


def timer(label):
    t0 = time.time()

    def done():
        print("%s finished in %.1fs" % (label, time.time() - t0))
    return done
