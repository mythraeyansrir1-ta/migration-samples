import os, time
import json

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import SQLContext
import pyspark.sql.functions as F

from synthmart.channel_model_commercial.config import cfg, LOCAL_OUT


class SqlHelper(object):
    """Runs SQL strings and keeps a log of what ran (the team reviews it in the run notes)."""

    def __init__(self, spark, verbose=True):

        self.spark = spark

        self.verbose = verbose

        self.sql_log = []

        # the old notebooks passed this around, some functions still want it
        self.sqlContext = SQLContext(spark.sparkContext)


    def run(self, sql, label=None):

        t0 = time.time()

        if self.verbose:
            print("---- " + (label or "sql") + " ----")
            print(sql.strip()[:2000])

        df = self.spark.sql(sql)

        self.sql_log.append({"label": label, "secs": round(time.time() - t0, 2), "chars": len(sql)})

        return df


    def view(self, df, name):

        df.createOrReplaceTempView(name)

        return name


    def dump_log(self, name="sql_log.json"):

        if not os.path.exists(LOCAL_OUT):
            os.makedirs(LOCAL_OUT)

        path = os.path.join(LOCAL_OUT, name)

        with open(path, "w") as fh:
            json.dump(self.sql_log, fh, indent=1)

        return path


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    assert len(df.take(1)) > 0, tbl_nm + " is empty"


def align_columns(df: DF, expected) -> DF:
    # add missing columns as 0 and order them like expected
    for c in expected:
        if c not in df.columns:
            print("adding missing column", c)
            df = df.withColumn(c, F.lit(0))
    extra = [c for c in df.columns if c not in expected]
    return df.select(*(list(expected) + extra))


def numeric_columns(df: DF):
    out = []
    for name, typ in df.dtypes:
        if typ in ("int", "bigint", "double", "float", "smallint", "tinyint") or typ.startswith("decimal"):
            out.append(name)
    return out


def safe_share(num, den):
    return F.when(F.col(den) > 0, F.col(num) / F.col(den)).otherwise(F.lit(0.0))


def in_list(values):
    # ('A','B') style list for SQL strings
    return "(" + ",".join("'" + v + "'" for v in values) + ")"


def parquet_path(run_date, period):
    return "/tables/" + str(cfg.data_mart_name) + "/" + cfg.area + "/FD_" + cfg.area + "_" + str(run_date) + "/" + str(period) + ".parquet"
