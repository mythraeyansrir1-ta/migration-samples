from itertools import chain

from pyspark import SparkContext
from pyspark.sql import SQLContext
import pyspark.sql.functions as F


def get_sql_context(sc=None):
    # left over from the Spark 1.6 jobs; a couple of notebooks still call it
    sc = sc or SparkContext._active_spark_context
    return SQLContext(sc)


def pct_change(curr_col, prior_col, cap=10.0):
    # (curr - prior) / |prior|, null when prior is 0 or missing, capped at +-cap
    raw = F.when(F.col(prior_col).isNull() | (F.col(prior_col) == 0), F.lit(None)) \
           .otherwise((F.col(curr_col) - F.col(prior_col)) / F.abs(F.col(prior_col)))
    return F.when(raw > cap, F.lit(cap)).when(raw < -cap, F.lit(-cap)).otherwise(raw)


def wide_to_long(df, key_cols, value_cols, name_col="feature_nm", value_col="value"):
    # explode a map of feature -> value into rows
    kv = F.create_map(*chain.from_iterable((F.lit(c), F.col(c).cast("double")) for c in value_cols))
    return (df.select(*key_cols, F.explode(kv).alias(name_col, value_col)))


def suffix_columns(df, suffix, exclude=("cust_id", "period")):
    for c in df.columns:
        if c not in exclude:
            df = df.withColumnRenamed(c, c + suffix)
    return df


def common_numeric_columns(a, b, candidates):
    out = []
    for c in candidates:
        if c in a.columns and c in b.columns:
            dt = dict(a.dtypes).get(c)
            if dt and dt != "string":
                out.append(c)
    return out


def log_ratio(curr_col, prior_col):
    # log(curr / prior) for strictly positive values, symmetric alternative to pct_change
    return F.when((F.col(curr_col) > 0) & (F.col(prior_col) > 0),
                  F.log(F.col(curr_col) / F.col(prior_col))).otherwise(F.lit(None))


def clip_expr(col_nm, lo, hi):
    return F.when(F.col(col_nm) < lo, F.lit(lo)).when(F.col(col_nm) > hi, F.lit(hi)).otherwise(F.col(col_nm))


def direction(col_nm, eps=1e-6):
    # -1 / 0 / 1
    return F.when(F.col(col_nm) > eps, 1).when(F.col(col_nm) < -eps, -1).otherwise(0)


def describe_delta(df, value_col="delta_pct"):
    return df.groupBy("feature_nm").agg(
        F.count(F.lit(1)).alias("n"),
        F.avg(value_col).alias("mean"),
        F.expr("percentile_approx(%s, 0.5)" % value_col).alias("p50"),
        F.min(value_col).alias("min"),
        F.max(value_col).alias("max"),
    )
