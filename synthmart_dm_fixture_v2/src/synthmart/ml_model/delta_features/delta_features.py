import os
import sys
import time
from datetime import datetime

from pyspark.sql import DataFrame as DF, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import prior_period, to_period, last_sunday
from synthmart.ml_model.delta_features.delta_utils import (
    pct_change,
    wide_to_long,
    suffix_columns,
    common_numeric_columns,
    describe_delta,
)
from lakeio.io import write_hive_table_from_schema, write_table_from_schema
from lakeio.io import set_data_config

# Creating variables
data_mart_name = config.data_mart_name
DELTA_TABLE = "SYNTH_FEATURES.ftr_delta_features"
SOURCE_TABLE = "SYNTH_FEATURES.ftr_model_input"
MIN_ABS_DELTA = 0.0001       # smaller deltas are written as 0
DELTA_COLS = spark_model_config.delta_source_cols
# DELTA_COLS = ["total_bal", "product_cnt", "bureau_score"]     # v1


def model_input_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def delta_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/DELTA/FD_DELTA_" + str(run_date) + "/" + str(period) + ".parquet"


def read_month(spark: SparkSession, run_date: str, period: str) -> DF:
    """Reads one month of model input, parquet first and the hive table as a fallback.

    Args:
        spark (SparkSession): Active session.
        run_date (str): Run date yyyy-mm-dd of the MODEL_INPUT build.
        period (str): Period yyyymm to keep.

    Returns:
        DataFrame: cust_id, period and the delta source columns.
    """
    try:
        df = spark.read.parquet(model_input_path(run_date, period))
        df = df.where(F.col("period") == period)
        src = "parquet"
    except Exception as e:  # the AnalysisException text is long, keep the first line only
        print("parquet read failed for", period, str(e).split("\n")[0])
        df = spark.sql(f"SELECT * FROM {SOURCE_TABLE} WHERE period = '{period}'")
        src = "hive"
    keep = ["cust_id", "period"] + [c for c in DELTA_COLS if c in df.columns]
    print("read_month", period, src, len(keep) - 2, "delta cols")
    return df.select(*keep)


def prior_month_from_hive(spark: SparkSession, prior: str) -> DF:
    # the prior month is always in the hive table (the parquet folder is per run date)
    cols = ", ".join(DELTA_COLS)
    q = "SELECT cust_id, period, " + cols + " FROM SYNTH_FEATURES.ftr_model_input WHERE period = '" + prior + "'"
    return spark.sql(q)


def pair_months(curr: DF, prior: DF) -> DF:
    prior_s = suffix_columns(prior.drop("period"), "_prior")
    joined = curr.join(prior_s, "cust_id", "left")
    return joined


def compute_deltas(paired: DF, cols) -> DF:
    out = paired
    for c in cols:
        prior_c = c + "_prior"
        if prior_c not in paired.columns:
            print("no prior column for", c)
            continue
        out = (out.withColumn(c + "_abs", F.col(c).cast("double") - F.col(prior_c).cast("double"))
                  .withColumn(c + "_pct", pct_change(c, prior_c)))
    return out


def to_long(deltas: DF, cols) -> DF:
    # one row per cust_id / feature_nm
    frames = []
    for c in cols:
        if (c + "_abs") not in deltas.columns:
            continue
        frames.append(
            deltas.select(
                "cust_id",
                "period",
                F.lit(c).alias("feature_nm"),
                F.col(c).cast("double").alias("curr_val"),
                F.col(c + "_prior").cast("double").alias("prior_val"),
                F.col(c + "_abs").alias("delta_abs"),
                F.col(c + "_pct").alias("delta_pct"),
            )
        )
    if not frames:
        schema = StructType([StructField("cust_id", StringType()), StructField("period", StringType()),
                             StructField("feature_nm", StringType()), StructField("curr_val", DoubleType()),
                             StructField("prior_val", DoubleType()), StructField("delta_abs", DoubleType()),
                             StructField("delta_pct", DoubleType())])
        return deltas.sql_ctx.sparkSession.createDataFrame([], schema)
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out


def zero_small_deltas(df: DF) -> DF:
    return df.withColumn("delta_abs",
                         F.when(F.abs(F.col("delta_abs")) < MIN_ABS_DELTA, F.lit(0.0)).otherwise(F.col("delta_abs")))


def add_rank_within_feature(df: DF) -> DF:
    # rank customers by the size of the change, used by the insights team
    w = Window.partitionBy("feature_nm").orderBy(F.col("delta_pct").desc_nulls_last())
    return df.withColumn("chg_rank", F.dense_rank().over(w))


def new_and_lost_customers(spark: SparkSession, curr: DF, prior: DF, period: str) -> DF:
    curr.select("cust_id").createOrReplaceTempView("delta_curr_keys")
    prior.select("cust_id").createOrReplaceTempView("delta_prior_keys")
    # small side is always the prior-only list -> hint the broadcast
    res = spark.sql(f"""
        SELECT /*+ BROADCAST(p) */
               '{period}' AS period,
               sum(CASE WHEN p.cust_id IS NULL THEN 1 ELSE 0 END) AS new_cust_cnt,
               sum(CASE WHEN c.cust_id IS NULL THEN 1 ELSE 0 END) AS lost_cust_cnt,
               CAST(count(*) AS INT) AS union_cnt
        FROM delta_curr_keys c
        FULL OUTER JOIN delta_prior_keys p ON c.cust_id = p.cust_id
    """)
    res.show(1, False)
    return res


def check_delta_sanity(df: DF) -> None:
    # Grabbing one row to check if any values exist
    first = df.take(1)
    assert len(first) == 1, "delta frame is empty"
    bad = df.where(F.col("curr_val").isNull() & F.col("prior_val").isNull()).count()
    print("rows with no current and no prior value:", bad)
    stats = describe_delta(df)
    stats.orderBy("feature_nm").show(50, False)


def long_vs_wide_check(spark: SparkSession, period: str) -> None:
    # sanity: number of feature rows per customer should equal len(DELTA_COLS)
    chk = spark.sql(f"""
        SELECT n_feat, count(*) AS cust_cnt
        FROM (
            SELECT cust_id, count(DISTINCT feature_nm) AS n_feat
            FROM {DELTA_TABLE}
            WHERE period = '{period}' AND feature_nm <> 'seg_weight'
            GROUP BY cust_id
        ) t
        GROUP BY n_feat
        ORDER BY n_feat
    """)
    chk.show(20, False)


# def exploded_version(deltas):
#     # first version used a map + explode, slower because of the double cast
#     long = wide_to_long(deltas, ["cust_id", "period"], [c + "_abs" for c in DELTA_COLS], value_col="delta_abs")
#     long = long.withColumn("feature_nm", F.regexp_replace("feature_nm", "_abs$", ""))
#     return long


def segment_delta_summary(spark: SparkSession, final: DF, period: str) -> DF:
    # average % change per segment and feature, the insights team reads this from the run log
    seg = (spark.table("SYNTH_FEATURES.ftr_customer_360")
                .where(F.col("period") == period)
                .select("cust_id", "segment_cd"))
    out = (final.join(seg, "cust_id", "left")
                .groupBy("segment_cd")
                .pivot("feature_nm", DELTA_COLS)
                .agg(F.round(F.avg("delta_pct"), 4)))
    out.orderBy("segment_cd").show(20, False)
    return out


def flag_large_moves(final: DF, pct=0.5) -> DF:
    # customers with a >50% drop in total_bal or a product closed - used for the early warning list
    w = Window.partitionBy("cust_id")
    flagged = (final.withColumn("bal_drop",
                                F.max(F.when((F.col("feature_nm") == "total_bal") & (F.col("delta_pct") <= -pct), 1)
                                       .otherwise(0)).over(w))
                    .withColumn("product_drop",
                                F.max(F.when((F.col("feature_nm") == "product_cnt") & (F.col("delta_abs") < 0), 1)
                                       .otherwise(0)).over(w))
                    .where((F.col("bal_drop") == 1) | (F.col("product_drop") == 1))
                    .select("cust_id", "bal_drop", "product_drop")
                    .dropDuplicates(["cust_id"]))
    print("customers with large moves:", flagged.count())
    return flagged


def pivot_back_to_wide(final: DF) -> DF:
    # wide layout check: one column per feature, should match what training pivots
    wide = final.groupBy("cust_id", "period").pivot("feature_nm", DELTA_COLS).agg(F.first("delta_abs"))
    for c in DELTA_COLS:
        wide = wide.withColumnRenamed(c, c + "_d1")
    return wide


def null_delta_report(final: DF) -> None:
    rep = (final.groupBy("feature_nm")
                .agg(F.count(F.lit(1)).alias("n"),
                     F.sum(F.when(F.col("prior_val").isNull(), 1).otherwise(0)).alias("no_prior"),
                     F.sum(F.when(F.col("delta_pct").isNull(), 1).otherwise(0)).alias("no_pct"))
                .withColumn("no_prior_share", F.round(F.col("no_prior") / F.col("n"), 4))
                .orderBy("feature_nm"))
    rep.show(20, False)


def backfill(spark: SparkSession, run_dates) -> dict:
    """Rebuilds the delta table for a list of run dates (oldest first).

    Args:
        spark (SparkSession): Active session.
        run_dates (list): Run dates yyyy-mm-dd.

    Returns:
        dict: run_date -> row count written.
    """
    counts = {}
    for rd in run_dates:
        print("backfill delta", rd)
        out = main(spark, rd)
        counts[rd] = out.count() if out is not None else 0
    return counts


def direction_counts(final: DF) -> DF:
    # up / flat / down counts per feature
    d = final.withColumn("dir", F.when(F.col("delta_abs") > 0, "up")
                                  .when(F.col("delta_abs") < 0, "down")
                                  .otherwise("flat"))
    out = d.groupBy("feature_nm").pivot("dir", ["up", "flat", "down"]).count().fillna(0).orderBy("feature_nm")
    out.show(20, False)
    return out


def compare_with_previous_delta(spark: SparkSession, final: DF, period: str) -> None:
    # mean delta this month vs the previous month's delta table
    prev_period = prior_period(period)
    prev = (spark.table(DELTA_TABLE)
                 .where(F.col("period") == prev_period)
                 .groupBy("feature_nm")
                 .agg(F.avg("delta_pct").alias("prev_mean_pct")))
    curr = final.groupBy("feature_nm").agg(F.avg("delta_pct").alias("curr_mean_pct"))
    curr.join(prev, "feature_nm", "left").orderBy("feature_nm").show(20, False)


# def old_sql_delta(spark, period, prior):
#     return spark.sql("""
#         SELECT a.cust_id, a.total_bal - b.total_bal AS total_bal_delta,
#                a.product_cnt - b.product_cnt AS product_cnt_delta
#         FROM synth_features.ftr_model_input a
#         JOIN synth_features.ftr_model_input b ON a.cust_id = b.cust_id
#         WHERE a.period = '%s' AND b.period = '%s'
#     """ % (period, prior))


def expected_row_count(curr_cnt, n_cols):
    # one row per customer and delta column
    return curr_cnt * n_cols


def check_row_count(final: DF, curr_cnt: int, n_cols: int, tol=0.001) -> bool:
    exp = expected_row_count(curr_cnt, n_cols)
    got = final.count()
    ok = abs(got - exp) <= tol * max(exp, 1)
    print("delta rows %d expected %d -> %s" % (got, exp, "OK" if ok else "MISMATCH"))
    return ok


def build_deltas(spark: SparkSession, run_date: str) -> DF:
    period = to_period(run_date)
    prior = prior_period(period)
    prior_run_date = last_sunday(prior)

    print("delta build", period, "vs", prior, "(prior run date %s)" % prior_run_date)

    curr = read_month(spark, run_date, period)
    try:
        prev = read_month(spark, prior_run_date, prior)
    except Exception:
        prev = prior_month_from_hive(spark, prior)

    curr = curr.cache()
    prev = prev.cache()
    print(curr.count(), prev.count())

    new_and_lost_customers(spark, curr, prev, period)

    cols = common_numeric_columns(curr, prev, DELTA_COLS)
    print("delta columns:", cols)

    paired = pair_months(curr, prev)
    deltas = compute_deltas(paired, cols)
    long_df = to_long(deltas, cols)
    long_df = zero_small_deltas(long_df)

    curr.unpersist()
    prev.unpersist()
    return long_df


def describe_run(run_date, cols, t0):
    # one block in the log so the oozie email shows what was built
    lines = [
        "delta_features run %s" % run_date,
        "  period     : %s (vs %s)" % (to_period(run_date), prior_period(to_period(run_date))),
        "  features   : %s" % ", ".join(cols),
        "  min |delta|: %s" % MIN_ABS_DELTA,
        "  elapsed    : %.1fs" % (time.time() - t0),
    ]
    txt = "\n".join(lines)
    print(txt)
    return txt


# 2024-11: delta_pct was uncapped and a few customers had +40000% (prior balance 0.01) which broke the
# insights team's charts; pct_change now caps at +-10 (see delta_utils.pct_change)


def safe_round(v, nd=4):
    # python side rounding for the log lines (None / NaN safe)
    try:
        if v is None or v != v:
            return None
        return round(float(v), nd)
    except (TypeError, ValueError):
        return None


# def delta_two_months(curr, prior2):
#     # 2-month deltas were requested once (2024-08) and never used downstream
#     return compute_deltas(pair_months(curr, prior2), DELTA_COLS)


def main(spark: SparkSession, run_date=None, environment=None):

    run_date = run_date or config.run_date
    period = to_period(run_date)
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")

    set_data_config(spark, environment)
    spark.conf.set("spark.sql.shuffle.partitions", "400")

    t0 = time.time()
    final = build_deltas(spark, run_date)
    final = final.persist()
    print(final.count())

    check_delta_sanity(final)
    null_delta_report(final)
    direction_counts(final)
    try:
        compare_with_previous_delta(spark, final, period)
    except Exception as e:
        print("previous delta comparison failed:", e)
    segment_delta_summary(spark, final, period)
    moves = flag_large_moves(final)
    moves.groupBy("bal_drop", "product_drop").count().show()
    if os.getenv("SYNTH_DEBUG", "0") == "1":
        pivot_back_to_wide(final).show(5, False)

    for c in final.columns:
        if c not in ("cust_id", "period", "feature_nm"):
            final = final.withColumn(c, F.round(F.col(c), 6))

    write_hive_table_from_schema(spark, final, DELTA_TABLE, mode="overwrite")

    path = delta_path(run_date, period)
    # Coalesce to reduce small files on HDFS write
    write_table_from_schema(final.coalesce(10), path, DELTA_TABLE, mode="overwrite")
    print("written", path)

    long_vs_wide_check(spark, period)

    ranked = add_rank_within_feature(final)
    top = ranked.where(F.col("chg_rank") <= 5).orderBy("feature_nm", "chg_rank")
    top.show(30, False)

    final.unpersist()
    describe_run(run_date, DELTA_COLS, t0)
    print("delta_features done in %.1fs" % (time.time() - t0))
    return final


if __name__ == "__main__":
    spark = session_init()
    rd = sys.argv[1] if len(sys.argv) > 1 else config.run_date
    main(spark, rd)
    spark.stop()
