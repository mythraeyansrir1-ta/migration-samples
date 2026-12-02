"""Customer 360 extract -> IQ_Customer360.

Reads SYNTH_FEATURES.ftr_customer_360 for the period. When the Hive partition is
missing (features job writes parquet first and registers the partition later) the
parquet dataset for the period is read directly instead.
"""
import os, sys, time
import datetime

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.data_engineering.utils import (
    write_data_to_db_env,
    execute_stored_proc_env,
    get_most_recent_business_date,
    period_from_date,
)
from synthmart.iq_pipelines.schema_constants import (
    DATA_MART_NAME,
    IQ_CUSTOMER_360,
    IQ_C360_COLS,
    HOME_PATH,
)
from synthmart.iq_pipelines.udf_registration import register_udfs, py_bal_band
from synthmart.iq_pipelines.iq_utils import duplicate_key_check, null_rate_check


# Creating variables
data_mart_name = DATA_MART_NAME
AGE_BANDS = [(25, "18-24"), (35, "25-34"), (45, "35-44"), (55, "45-54"), (65, "55-64")]
TENURE_BANDS = [(12, "<1Y"), (36, "1-3Y"), (60, "3-5Y"), (120, "5-10Y")]
C360_COLS = ["cust_id", "segment_cd", "age_yrs", "tenure_months", "product_cnt", "total_bal",
             "total_rev_12m", "digital_flag", "region_cd"]


def c360_path(run_date: str, period: str) -> str:
    return "/tables/" + str(data_mart_name) + "/C360/FD_C360_" + str(run_date) + "/" + str(period) + ".parquet"


def read_c360(spark: SparkSession, run_date: str, period: str) -> DF:
    df = spark.sql(f"SELECT * FROM SYNTH_FEATURES.ftr_customer_360 WHERE period = '{period}'")
    if df.take(1):
        return df
    path = c360_path(run_date, period)
    print("hive partition empty, reading parquet", path)
    return spark.read.parquet(path).where(F.col("period") == period)


def band_sql(col: str, bands: list, top_label: str) -> str:
    parts = ["WHEN %s < %s THEN '%s'" % (col, hi, label) for hi, label in bands]
    return "CASE WHEN %s IS NULL THEN 'UNKNOWN' %s ELSE '%s' END" % (col, " ".join(parts), top_label)


def check_input_columns(df: DF) -> None:
    # the parquet fallback sometimes lags a column behind the Hive table
    missing = [c for c in C360_COLS if c not in df.columns]
    typed = {c: t for c, t in df.dtypes if c in C360_COLS}
    print("c360 input types:", typed)
    assert not missing, "c360 input missing %s" % missing


def check_output_columns(df: DF) -> None:
    lower = [c.lower() for c in IQ_C360_COLS if c.lower() not in [x.lower() for x in df.columns]]
    assert not lower, "IQ_Customer360 columns missing: %s" % lower


def band_distribution(out: DF) -> None:
    # age x tenure band grid, printed once per run
    grid = out.groupBy("age_band").pivot("tenure_band", ["<1Y", "1-3Y", "3-5Y", "5-10Y", "10Y+", "UNKNOWN"]) \
        .count().fillna(0).orderBy("age_band")
    grid.show(20, False)


def digital_share_by_segment(out: DF) -> dict:
    rows = out.groupBy("segment_cd").agg(F.round(F.avg("digital_flag"), 3).alias("digital_share")).take(20)
    shares = {r["segment_cd"]: r["digital_share"] for r in rows}
    print("digital share by segment:", shares)
    return shares


def region_check(out: DF, max_unk: float = 0.02) -> None:
    total = out.count() or 1
    unk = out.where(F.col("region_cd") == "UNK").count()
    print("UNK region share: %.3f" % (unk / float(total)))
    if unk / float(total) > max_unk:
        print("WARNING: region missing for more than %.0f%% of customers" % (max_unk * 100))


# ---- before the bands were done in SQL ----
# def add_bands(df):
#     df = df.withColumn("age_band", F.when(F.col("age_yrs") < 25, "18-24")
#                        .when(F.col("age_yrs") < 35, "25-34").otherwise("35+"))
#     df = df.withColumn("tenure_band", F.when(F.col("tenure_months") < 12, "<1Y").otherwise("1Y+"))
#     return df


def main(spark: SparkSession, run_date: str = None):
    environment = os.getenv("SQL_ENVIRONMENT", "dev")
    iq_table, proc = IQ_CUSTOMER_360

    run_date = run_date or get_most_recent_business_date(spark)
    period = period_from_date(run_date)
    print("c360 extract run_date", run_date, "period", period)

    src = read_c360(spark, run_date, period).cache()
    print("c360 rows:", src.count())
    check_input_columns(src)

    have_udf = "synth_bal_band" in register_udfs(spark, ["synth_bal_band"])

    src.createOrReplaceTempView("v_c360_src")
    out = spark.sql("""
        SELECT cust_id,
               segment_cd,
               {age} AS age_band,
               {ten} AS tenure_band,
               product_cnt,
               total_bal,
               total_rev_12m,
               digital_flag,
               coalesce(region_cd, 'UNK') AS region_cd,
               period
        FROM v_c360_src
        WHERE cust_id IS NOT NULL
    """.replace("{age}", band_sql("age_yrs", AGE_BANDS, "65+"))
       .replace("{ten}", band_sql("tenure_months", TENURE_BANDS, "10Y+")))

    if have_udf:
        out.createOrReplaceTempView("v_c360_out")
        bal_band = spark.sql("SELECT cust_id, synth_bal_band(total_bal) AS bal_band FROM v_c360_out")
    else:
        bal_band = out.select("cust_id", F.udf(py_bal_band)("total_bal").alias("bal_band"))
    bal_band.groupBy("bal_band").count().orderBy("bal_band").show()

    check_output_columns(out)
    null_rate_check(out, ["segment_cd", "total_bal"], iq_table)
    assert duplicate_key_check(out, iq_table) == 0

    band_distribution(out)
    digital_share_by_segment(out)
    region_check(out)

    # out.groupBy("age_band").count().show()
    # out.groupBy("tenure_band").count().show()

    t0 = time.time()
    write_data_to_db_env(out.select(*IQ_C360_COLS), iq_table, environment, HOME_PATH)
    execute_stored_proc_env(proc, environment, HOME_PATH, params=[period])
    print("c360 extract loaded in %.1fs" % (time.time() - t0))
    src.unpersist()


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=150, total_vcpu=4)
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
