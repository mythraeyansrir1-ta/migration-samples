import os, copy, time
import sys
import argparse

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import DoubleType, StringType
from pyspark.sql.window import Window
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from lakeio.io import write_hive_table_from_schema, invalidate_impala
from hive_apply import apply_hive


# Creating variables
cfg = spark_model_config
data_mart_name = config.data_mart_name
SCORES_TABLE = "SYNTH_MART.mart_attrition_scores"
HISTORY_TABLE = "SYNTH_MART.mart_score_history"
MODEL_NM = cfg.model_nm
MODEL_VERSION = cfg.model_version
BAND_HIGH = config.SCORE_BAND_HIGH
BAND_MED = config.SCORE_BAND_MED
MIN_SCORED_SHARE = 0.97     # share of model input rows that must get a score


def model_input_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"


def scores_path(run_date, period):
    return "/tables/" + str(data_mart_name) + "/SCORES/FD_SCORES_" + str(run_date) + "/" + str(period) + ".parquet"


def checking_dataframe_values(df: DF, tbl_nm: str) -> None:
    # Grabbing one row to check if any values exist
    assert len(df.take(1)) > 0, "Empty dataframe for " + tbl_nm


def load_models(pipeline_path=None, model_path=None):
    """Loads the fitted pipeline and the champion RF.

    Args:
        pipeline_path (str): PipelineModel folder.
        model_path (str): RandomForestClassificationModel folder.

    Returns:
        tuple: (PipelineModel, RandomForestClassificationModel or None)
    """
    pipeline_path = pipeline_path or cfg.pipeline_path
    model_path = model_path or cfg.model_path
    print("loading pipeline", pipeline_path)
    pipe = PipelineModel.load(pipeline_path)
    try:
        rf = RandomForestClassificationModel.load(model_path)
        print("rf loaded, trees:", rf.getNumTrees, "features:", rf.numFeatures)
    except Exception as e:
        print("could not load the bare RF, scoring with the pipeline's last stage:", e)
        rf = None
    return pipe, rf


def read_scoring_input(spark, run_date, period):
    path = model_input_path(run_date, period)
    try:
        df = session_init().read.parquet(path).where(F.col("period") == period)
    except Exception as e:
        print("eeeee parquet missing, using hive:", str(e)[:120])
        df = spark.sql(f"SELECT * FROM SYNTH_FEATURES.ftr_model_input WHERE period = '{period}'")
    return df


def active_only(spark, df):
    # closed customers are still in the model input for one month
    act = spark.table("SYNTH_CORE.core_customer_dim").where(F.col("is_active") == 1).select("cust_id")
    return df.join(act, "cust_id", "inner")


def prepare(df):
    for field in df.schema.fields:
        if field.dataType.typeName() == "decimal":
            df = df.withColumn(field.name, F.col(field.name).cast(DoubleType()))
    # same null handling as training
    num = [c for c, t in df.dtypes if t in ("double", "int", "smallint", "tinyint", "float", "bigint")]
    df = df.fillna(-999.0, subset=[c for c in num if c != cfg.label_col])
    df = df.fillna({"segment_cd": "UNK", "region_cd": "UNK", "engagement_band": "NONE"})
    return df


def add_missing_model_columns(df, pipe):
    # columns the pipeline was trained with but the input no longer has
    needed = []
    for st in pipe.stages:
        if hasattr(st, "getInputCols"):
            try:
                needed.extend(st.getInputCols())
            except Exception:
                pass
        elif hasattr(st, "getInputCol"):
            try:
                needed.append(st.getInputCol())
            except Exception:
                pass
    produced = set()
    for st in pipe.stages:
        for getter in ("getOutputCol", "getOutputCols"):
            if hasattr(st, getter):
                try:
                    v = getattr(st, getter)()
                    produced.update(v if isinstance(v, list) else [v])
                except Exception:
                    pass
    have = set(df.columns)
    missing = [c for c in needed if c not in have and c not in produced]
    for c in missing:
        print("adding missing model column", c)
        df = df.withColumn(c, F.lit(-999.0))
    return df


def score(df, pipe, rf=None):
    if rf is None:
        pred = pipe.transform(df)
    else:
        # run the feature stages of the pipeline, then the champion RF
        feat = df
        for st in pipe.stages[:-1]:
            feat = st.transform(feat)
        pred = rf.transform(feat)
    p1 = F.udf(lambda v: float(v[1]) if v is not None else None, DoubleType())
    return pred.withColumn("score", p1(F.col("probability"))).select("cust_id", "segment_cd", "score")


def add_deciles(scored):
    # decile 1 = highest risk
    w = Window.orderBy(F.col("score").desc())
    return scored.withColumn("score_decile", F.ntile(10).over(w).cast("tinyint"))


def add_bands(spark, scored, run_date):
    scored.createOrReplaceTempView("scored_attrition")
    banded = spark.sql(f"""
        SELECT cust_id,
               '{MODEL_NM}' AS model_nm,
               score,
               CAST(score_decile AS TINYINT) AS score_decile,
               CASE
                   WHEN score >= {BAND_HIGH} THEN 'HIGH'
                   WHEN score >= {BAND_MED} THEN 'MEDIUM'
                   WHEN score IS NULL THEN 'UNSCORED'
                   ELSE 'LOW'
               END AS score_band,
               '{MODEL_VERSION}' AS model_version,
               '{run_date}' AS run_date
        FROM scored_attrition
    """)
    return banded


def score_summary(banded):
    s = (banded.groupBy("score_band")
               .agg(F.count(F.lit(1)).alias("n"), F.avg("score").alias("avg_score"),
                    F.min("score").alias("min_score"), F.max("score").alias("max_score"))
               .orderBy("score_band"))
    s.show(10, False)
    dec = banded.groupBy("score_decile").agg(F.min("score").alias("cutoff")).orderBy("score_decile")
    dec.show(10, False)
    return dec


def compare_with_last_run(spark, banded, run_date):
    # band shift vs the previous run in the history table
    prev_rd = spark.sql(
        "SELECT max(run_date) AS rd FROM " + HISTORY_TABLE + " WHERE model_nm = '" + MODEL_NM + "' AND run_date < '" + run_date + "'"
    ).first()["rd"]
    if prev_rd is None:
        print("no previous run in history")
        return None
    prev = spark.sql(f"""
        SELECT cust_id, score AS prev_score
        FROM SYNTH_MART.mart_score_history
        WHERE model_nm = '{MODEL_NM}' AND run_date = '{prev_rd}'
    """)
    j = banded.join(prev, "cust_id", "left")
    stats = j.agg(
        F.corr("score", "prev_score").alias("corr"),
        F.avg(F.abs(F.col("score") - F.col("prev_score"))).alias("mean_abs_chg"),
        F.sum(F.when(F.col("prev_score").isNull(), 1).otherwise(0)).alias("new_custs"),
    ).first()
    print("vs %s: corr=%s mean_abs_chg=%s new=%s" % (prev_rd, stats["corr"], stats["mean_abs_chg"], stats["new_custs"]))
    return stats


def check_coverage(model_input, banded):
    n_in = model_input.select("cust_id").distinct().count()
    n_out = banded.where(F.col("score").isNotNull()).count()
    share = float(n_out) / n_in if n_in else 0.0
    print("scored %d of %d customers (%.2f%%)" % (n_out, n_in, 100 * share))
    if share < MIN_SCORED_SHARE:
        raise RuntimeError("only %.2f%% of customers scored" % (100 * share))
    return share


def write_scores(spark, banded, run_date, period):
    apply_hive(spark, database="SYNTH_MART", tables=["mart_attrition_scores", "mart_score_history"])

    checking_dataframe_values(banded, SCORES_TABLE)
    write_hive_table_from_schema(spark, banded, SCORES_TABLE, mode="overwrite")

    # history keeps every run: plain append
    hist = banded.select("cust_id", "model_nm", "score", "run_date")
    hist.write.insertInto(HISTORY_TABLE)

    path = scores_path(run_date, period)
    final = banded.withColumn("period", F.lit(period))
    # Coalesce to reduce small files on HDFS write
    final.coalesce(10).write.mode("overwrite").partitionBy("run_date").parquet(path)
    print("scores parquet ->", path)

    invalidate_impala(SCORES_TABLE)
    invalidate_impala(HISTORY_TABLE)
    return path


def governance_checks(banded):
    """Checks the regulator-facing rules on the score table.

    Args:
        banded (DataFrame): Output of add_bands.

    Returns:
        list: Failed check names (empty when all pass).
    """
    failed = []

    r = banded.agg(
        F.min("score").alias("mn"),
        F.max("score").alias("mx"),
        F.sum(F.when(F.isnan("score"), 1).otherwise(0)).alias("nan_cnt"),
        F.countDistinct("score_decile").alias("n_dec"),
        F.countDistinct("model_version").alias("n_ver"),
    ).first()

    if r["mn"] is not None and r["mn"] < 0.0:
        failed.append("score_below_0")
    if r["mx"] is not None and r["mx"] > 1.0:
        failed.append("score_above_1")
    if r["nan_cnt"]:
        failed.append("nan_scores")
    if r["n_dec"] != 10:
        failed.append("deciles_%s" % r["n_dec"])
    if r["n_ver"] != 1:
        failed.append("mixed_model_versions")

    # high band should not be more than 25% of the base
    high_share = banded.where(F.col("score_band") == "HIGH").count() / float(max(1, banded.count()))
    if high_share > 0.25:
        failed.append("high_band_share_%.2f" % high_share)

    for f in failed:
        print("GOVERNANCE CHECK FAILED:", f)

    return failed


def segment_report(banded, model_input, out_dir="output/scoring"):
    # band mix by segment, csv for the retention team
    seg = (banded.join(model_input.select("cust_id", "segment_cd"), "cust_id", "left")
                 .groupBy("segment_cd")
                 .pivot("score_band", ["HIGH", "MEDIUM", "LOW", "UNSCORED"])
                 .count()
                 .fillna(0)
                 .orderBy("segment_cd"))
    pdf = seg.toPandas()
    pdf["total"] = pdf[["HIGH", "MEDIUM", "LOW", "UNSCORED"]].sum(axis=1)
    pdf["high_pct"] = (100.0 * pdf["HIGH"] / pdf["total"]).round(2)
    os.makedirs(out_dir, exist_ok=True)
    pdf.to_csv(os.path.join(out_dir, "band_by_segment.csv"), index=False)
    print(pdf)
    return pdf


def score_histogram(banded, out_path="output/plots/score_hist.png"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    # histogram computed in spark, only the bin counts come back
    bins = (banded.withColumn("bin", F.floor(F.col("score") * 50) / 50.0)
                  .groupBy("bin").count().orderBy("bin"))
    rows = bins.toLocalIterator()
    xs, ys = [], []
    for r in rows:
        xs.append(r["bin"])
        ys.append(r["count"])
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(xs, ys, width=0.018)
    ax.axvline(BAND_MED, linestyle=":", color="orange")
    ax.axvline(BAND_HIGH, linestyle="--", color="red")
    ax.set_xlabel("score")
    ax.set_title("attrition score distribution")
    d = os.path.dirname(out_path)
    if d and not os.path.exists(d):
        os.makedirs(d)
    fig.savefig(out_path, dpi=110)
    plt.close(fig)
    return out_path


def rescore_history(spark, run_dates, pipe, rf=None):
    # re-scores old months with the new model for the back-test (no writes)
    out = {}
    for rd in run_dates:
        pr = to_period(rd)
        try:
            mi = prepare(read_scoring_input(spark, rd, pr))
        except Exception as e:
            print("skip", rd, e)
            continue
        s = add_deciles(score(add_missing_model_columns(mi, pipe), pipe, rf))
        out[rd] = s.groupBy("score_decile").agg(F.avg("score").alias("avg_score")).orderBy("score_decile")
        print("rescored", rd)
        out[rd].show(10)
    return out


# old scoring, before the pipeline was saved as one object (2023)
# def score_old(spark, df):
#     si = StringIndexerModel.load("/tables/SYNTH_MART/ATTRITION/ModelObj/si_segment")
#     va = VectorAssembler(inputCols=FEATS, outputCol="features")
#     rf = RandomForestClassificationModel.load("/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2023-11-26")
#     return rf.transform(va.transform(si.transform(df)))


def decile_migration(spark, banded, run_date):
    """Decile migration matrix vs the previous run of the score table.

    Args:
        spark (SparkSession): Active session.
        banded (DataFrame): Current scores.
        run_date (str): Current run date.

    Returns:
        DataFrame: prev_decile x score_decile counts, or None when there is no previous run.
    """
    prev_all = spark.table("SYNTH_MART.mart_attrition_scores").where(
        (F.col("model_nm") == MODEL_NM) & (F.col("run_date") < run_date))
    prev_rd = prev_all.agg(F.max("run_date")).first()[0]
    if prev_rd is None:
        return None
    prev = prev_all.where(F.col("run_date") == prev_rd).select("cust_id", F.col("score_decile").alias("prev_decile"))
    mig = (banded.select("cust_id", "score_decile")
                 .join(prev, "cust_id", "inner")
                 .groupBy("prev_decile")
                 .pivot("score_decile", list(range(1, 11)))
                 .count()
                 .fillna(0)
                 .orderBy("prev_decile"))
    print("decile migration vs", prev_rd)
    mig.show(10, False)
    return mig


def score_by_region(spark, banded):
    # average score and HIGH share by region, for the regional retention leads
    reg = spark.table("SYNTH_CORE.core_customer_dim").select("cust_id", "region_cd")
    by_reg = (banded.join(reg, "cust_id", "left")
                    .groupBy("region_cd")
                    .agg(F.count(F.lit(1)).alias("cust_cnt"),
                         F.avg("score").alias("avg_score"),
                         F.avg(F.when(F.col("score_band") == "HIGH", 1.0).otherwise(0.0)).alias("high_share"))
                    .orderBy(F.col("high_share").desc()))
    by_reg = by_reg.cache()
    by_reg.show(30, False)
    return by_reg


def high_risk_concentration(banded, top_pct=0.05):
    # share of total risk mass in the top 5% of customers
    w = Window.orderBy(F.col("score").desc())
    ranked = banded.select("score").withColumn("pct_rank", F.percent_rank().over(w))
    r = ranked.agg(
        F.sum(F.when(F.col("pct_rank") <= top_pct, F.col("score")).otherwise(0.0)).alias("top_mass"),
        F.sum("score").alias("total_mass"),
    ).first()
    share = (r["top_mass"] or 0.0) / r["total_mass"] if r["total_mass"] else 0.0
    print("top %.0f%% of customers hold %.1f%% of the risk mass" % (100 * top_pct, 100 * share))
    return share


def write_run_manifest(run_date, path, cutoffs_df=None, failed=None, out_dir="output/scoring"):
    import json
    manifest = {
        "run_date": run_date,
        "model_nm": MODEL_NM,
        "model_version": MODEL_VERSION,
        "pipeline_path": cfg.pipeline_path,
        "model_path": cfg.model_path,
        "scores_path": path,
        "governance_failed": failed or [],
        "bands": {"HIGH": BAND_HIGH, "MEDIUM": BAND_MED},
        "written": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "manifest_%s.json" % run_date)
    with open(out, "w") as fh:
        json.dump(manifest, fh, indent=1)
    return out


def expected_band_mix():
    # rough expected shares from the 2025 validation, used only to flag big swings in the log
    return {"HIGH": 0.06, "MEDIUM": 0.18, "LOW": 0.76}


def band_mix_check(banded, tol=0.5):
    total = float(banded.count()) or 1.0
    mix = banded.groupBy("score_band").count()
    exp = expected_band_mix()
    for band_nm, share_exp in exp.items():
        n = mix.where(F.col("score_band") == band_nm).agg(F.sum("count")).first()[0] or 0
        share = n / total
        if abs(share - share_exp) > tol * share_exp:
            print("band %s share %.3f vs expected %.3f" % (band_nm, share, share_exp))
    return True


def band_for(score, high=BAND_HIGH, med=BAND_MED):
    # python mirror of the CASE in add_bands, used by the unit tests and the notebook
    if score is None:
        return "UNSCORED"
    if score >= high:
        return "HIGH"
    if score >= med:
        return "MEDIUM"
    return "LOW"


def format_run_summary(run_date, n_scored, share, failed, elapsed):
    lines = [
        "attrition scoring %s" % run_date,
        "  model      : %s %s" % (MODEL_NM, MODEL_VERSION),
        "  scored     : %s customers (%.2f%% coverage)" % (n_scored, 100 * share),
        "  governance : %s" % ("OK" if not failed else ", ".join(failed)),
        "  elapsed    : %.1f min" % (elapsed / 60.0),
    ]
    return "\n".join(lines)


# def score_both_models(df, pipe, gbt_path):
#     # GBT challenger scored next to the RF for two months in 2025, stopped (scores 0.93 correlated)
#     gbt = GBTClassificationModel.load(gbt_path)
#     ...


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--run-date", default=cfg.scoring_date)
    p.add_argument("--pipeline-path", default=None)
    p.add_argument("--model-path", default=None)
    p.add_argument("--no-write", action="store_true")
    return p.parse_args(argv)


def main(spark: SparkSession, run_date=None, pipeline_path=None, model_path=None, write=True):

    run_date = run_date or cfg.scoring_date
    period = to_period(run_date)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(50 * 1024 * 1024))

    pipe, rf = load_models(pipeline_path, model_path)

    model_input = read_scoring_input(spark, run_date, period)
    model_input = active_only(spark, model_input)
    model_input = prepare(model_input)
    model_input = add_missing_model_columns(model_input, pipe)
    model_input = model_input.cache()
    print("rows to score:", model_input.count())

    t0 = time.time()
    scored = score(model_input, pipe, rf)
    scored = add_deciles(scored)
    banded = add_bands(spark, scored, run_date)
    banded = banded.cache()
    print(banded.count(), "scored in %.1fs" % (time.time() - t0))

    share = check_coverage(model_input, banded)
    print(format_run_summary(run_date, banded.count(), share, [], time.time() - t0))
    score_summary(banded)

    failed = governance_checks(banded)
    if failed and os.getenv("SYNTH_IGNORE_GOVERNANCE", "0") != "1":
        raise RuntimeError("governance checks failed: %s" % failed)

    segment_report(banded, model_input)
    high_risk_concentration(banded)
    band_mix_check(banded)
    regions = score_by_region(spark, banded)
    try:
        decile_migration(spark, banded, run_date)
    except Exception as e:
        print("decile migration failed:", e)
    regions.unpersist()

    score_histogram(banded)

    if os.getenv("SYNTH_BACKTEST", "0") == "1":
        rescore_history(spark, cfg.training_dates, pipe, rf)

    try:
        compare_with_last_run(spark, banded, run_date)
    except Exception as e:
        print("history comparison failed:", e)

    if write:
        write_scores(spark, banded, run_date, period)
        write_run_manifest(run_date, scores_path(run_date, period), failed=failed)

    model_input.unpersist()
    banded.unpersist()
    return banded


if __name__ == "__main__":
    args = parse_args()
    spark = session_init()
    main(spark, args.run_date, args.pipeline_path, args.model_path, write=not args.no_write)
    spark.stop()
