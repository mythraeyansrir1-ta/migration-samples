import os, time

from pyspark import SparkContext
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from synthmart.channel_model_consumer import config


def get_spark():
    # some of the old scripts start from the context and wrap it, keep working with both
    sc = SparkContext.getOrCreate()
    return SparkSession(sc)


def parquet_path(run_date=None, period=None):
    run_date = run_date or config.run_date
    period = period or config.period
    return "/tables/" + str(config.data_mart_name) + "/" + config.area + "/FD_" + config.area + "_" + str(run_date) + "/" + str(period) + ".parquet"


def next_period(period):
    y, m = int(period[:4]), int(period[4:])
    return "%04d%02d" % ((y + 1, 1) if m == 12 else (y, m + 1))


def prev_period(period):
    y, m = int(period[:4]), int(period[4:])
    return "%04d%02d" % ((y - 1, 12) if m == 1 else (y, m - 1))


def cache_and_count(df, name=""):
    df = df.persist()
    t0 = time.time()
    n = df.count()
    print("cached %s: %s rows (%.1fs)" % (name, n, time.time() - t0))
    return df, n


def zero_fill(df, cols):
    # counts that are missing mean zero activity
    for c in cols:
        if c in df.columns:
            df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    return df


def ensure_dir(path):
    d = path if not os.path.splitext(path)[1] else os.path.dirname(path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    return path


def log_step(name):
    # prints a banner and returns the start time
    print("=" * 10, name, time.strftime("%H:%M:%S"), "=" * 10)
    return time.time()
