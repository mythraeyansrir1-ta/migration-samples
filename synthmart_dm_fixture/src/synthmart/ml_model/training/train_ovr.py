# Value segment model (4 classes) - one-vs-rest logistic regression.
# Experimental: used by the retention team to size offers, results only go to output/metrics.
import os
import sys
import json

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.ml.classification import LogisticRegression, OneVsRest
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period

# Creating variables
cfg = spark_model_config
VALUE_LABEL = "value_seg"
OVR_FEATURES = ["total_bal", "product_cnt", "bureau_score", "utilization_pct", "bal_trend_3m", "digital_flag"]
CLASS_NAMES = {0: "low", 1: "core", 2: "high", 3: "top"}
METRIC_DIR = "output/metrics"


def read_input(spark, run_date):
    period = to_period(run_date)
    path = "/tables/" + str(cfg.data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(run_date) + "/" + str(period) + ".parquet"
    return session_init().read.parquet(path).where(F.col("period") == period)


def value_cutoffs(spark, period):
    # quartiles of 12 month revenue for the period
    row = spark.sql(f"""
        SELECT percentile_approx(total_rev_12m, array(0.25, 0.5, 0.9)) AS q
        FROM SYNTH_FEATURES.ftr_revenue_monthly
        WHERE period = '{period}' AND total_rev_12m > 0
    """).first()
    return [float(x) for x in row["q"]]


def add_value_label(df, cuts):
    q25, q50, q90 = cuts
    return df.withColumn(
        VALUE_LABEL,
        F.when(F.col("total_rev_12m") >= q90, 3)
         .when(F.col("total_rev_12m") >= q50, 2)
         .when(F.col("total_rev_12m") >= q25, 1)
         .otherwise(0)
         .cast("double"),
    )


def per_class_metrics(pred):
    # precision / recall per class from the prediction frame
    agg = (pred.groupBy(VALUE_LABEL, "prediction").count()).toPandas()
    out = {}
    for k, name in CLASS_NAMES.items():
        tp = agg[(agg[VALUE_LABEL] == k) & (agg["prediction"] == k)]["count"].sum()
        fp = agg[(agg[VALUE_LABEL] != k) & (agg["prediction"] == k)]["count"].sum()
        fn = agg[(agg[VALUE_LABEL] == k) & (agg["prediction"] != k)]["count"].sum()
        prec = float(tp) / (tp + fp) if (tp + fp) else 0.0
        rec = float(tp) / (tp + fn) if (tp + fn) else 0.0
        out[name] = {"precision": round(prec, 4), "recall": round(rec, 4), "support": int(tp + fn)}
        print("%-5s precision=%.3f recall=%.3f support=%d" % (name, prec, rec, tp + fn))
    return out


def class_weights(df):
    # inverse frequency, LR in this spark version has no weightCol on OneVsRest so only printed
    row = df.groupBy().pivot(VALUE_LABEL, [0.0, 1.0, 2.0, 3.0]).count().first()
    total = float(sum([v or 0 for v in row])) or 1.0
    return {int(float(k)): round(total / (4.0 * (row[k] or 1)), 3) for k in row.asDict()}


# old version: 3 classes on total_bal instead of revenue
# def add_value_label_v1(df):
#     return df.withColumn(VALUE_LABEL, F.when(F.col("total_bal") > 250000, 2)
#                                        .when(F.col("total_bal") > 25000, 1).otherwise(0).cast("double"))


def plot_per_class(per_class, run_date, out_dir="output/plots"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    names = list(per_class.keys())
    prec = [per_class[n]["precision"] for n in names]
    rec = [per_class[n]["recall"] for n in names]
    fig, ax = plt.subplots(figsize=(6, 4))
    xs = range(len(names))
    ax.bar([x - 0.2 for x in xs], prec, width=0.4, label="precision")
    ax.bar([x + 0.2 for x in xs], rec, width=0.4, label="recall")
    ax.set_xticks(list(xs))
    ax.set_xticklabels(names)
    ax.legend()
    ax.set_title("value segment OvR - " + run_date)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "ovr_value_seg_%s.png" % run_date)
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


# tried a multinomial LR directly (family="multinomial"), same f1 (0.61), OvR kept because the
# per class coefficients are easier to explain to the retention team
# lr_multi = LogisticRegression(family="multinomial", labelCol=VALUE_LABEL, maxIter=100)


def main(spark: SparkSession, run_date=None):

    run_date = run_date or cfg.scoring_date
    period = to_period(run_date)

    df = read_input(spark, run_date)
    cuts = value_cutoffs(spark, period)
    print("value cut-offs", cuts)

    df = add_value_label(df, cuts)
    feats = [c for c in OVR_FEATURES if c in df.columns]
    for c in feats:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = df.fillna(0.0, subset=feats).cache()
    print("rows", df.count())

    df.groupBy(VALUE_LABEL).count().orderBy(VALUE_LABEL).show()
    print("class weights (info only):", class_weights(df))

    train, test = df.randomSplit([0.75, 0.25], seed=config.SEED)

    assembler = VectorAssembler(inputCols=feats, outputCol="features")
    lr = LogisticRegression(maxIter=50, regParam=0.01, elasticNetParam=0.0, labelCol=VALUE_LABEL, featuresCol="features")
    ovr = OneVsRest(classifier=lr, labelCol=VALUE_LABEL, featuresCol="features", predictionCol="prediction")

    train_v = assembler.transform(train)
    test_v = assembler.transform(test)

    model = ovr.fit(train_v)
    pred = model.transform(test_v)

    evaluator = MulticlassClassificationEvaluator(labelCol=VALUE_LABEL, predictionCol="prediction")
    metrics = {}
    for m in ["f1", "accuracy", "weightedPrecision", "weightedRecall"]:
        metrics[m] = evaluator.evaluate(pred, {evaluator.metricName: m})
    print(json.dumps(metrics, indent=1))
    metrics["per_class"] = per_class_metrics(pred)

    # per class coefficients (one LR per class)
    for i, sub in enumerate(model.models):
        coefs = sub.coefficients.toArray()
        print(CLASS_NAMES.get(i), dict(zip(feats, [round(float(c), 4) for c in coefs])))

    cm = (pred.groupBy(F.col(VALUE_LABEL).cast("bigint").alias("actual"), F.col("prediction").cast("bigint").alias("pred"))
              .count().orderBy("actual", "pred"))
    cm.show(20)

    os.makedirs(METRIC_DIR, exist_ok=True)
    plot_per_class(metrics["per_class"], run_date)

    with open(os.path.join(METRIC_DIR, "ovr_value_seg_%s.json" % run_date), "w") as fh:
        json.dump({"cutoffs": cuts, "features": feats, "metrics": metrics}, fh, indent=1)

    # model.save("/tables/SYNTH_MART/ATTRITION/ModelObj/model_ovr_value" + run_date)   # not promoted yet
    df.unpersist()
    return model, metrics


if __name__ == "__main__":
    spark = session_init()
    main(spark, sys.argv[1] if len(sys.argv) > 1 else None)
    spark.stop()
