import os, sys, time
import json
import pickle

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression, OneVsRest
import pyspark.sql.functions as F

from sparkprofile import generate_spark_instance
from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNELS, CHANNEL_TO_IDX
from synthmart.channel_model_consumer import sample_prep, evaluation, plots
from synthmart.channel_model_consumer.utils import ensure_dir


# two models trained on the same sample:
#   1. spark one-vs-rest logistic regression (scores the full book on the cluster)
#   2. sklearn random forest on a driver-side sample (challenger, blended in score.py)


def make_assembler(cols=None):
    cols = cols or config.feature_cols
    return VectorAssembler(inputCols=list(cols), outputCol="features", handleInvalid="keep")


def make_ovr(reg_param=None):
    lr = LogisticRegression(
        featuresCol="features",
        labelCol=config.label_idx_col,
        maxIter=config.lr_params["maxIter"],
        regParam=reg_param if reg_param is not None else config.lr_params["regParam"],
        elasticNetParam=config.lr_params["elasticNetParam"],
        standardization=True,
    )
    return OneVsRest(classifier=lr, featuresCol="features", labelCol=config.label_idx_col,
                     predictionCol="prediction", parallelism=len(CHANNELS))


def train_spark(train_df, test_df):
    asm = make_assembler()
    tr = asm.transform(train_df)
    te = asm.transform(test_df)
    t0 = time.time()
    model = make_ovr().fit(tr)
    print("one-vs-rest fit in %.1fs" % (time.time() - t0))
    pred = model.transform(te).select("cust_id", config.label_idx_col, "prediction")
    # test set predictions are small enough for the driver
    pdf = pred.toPandas()
    metrics = evaluation.evaluate_all(pdf[config.label_idx_col], pdf["prediction"], name="spark_ovr")
    return model, metrics, pdf


def coefficients(model):
    # one LR per class, pull the coefficient vectors for the model doc
    out = {}
    for i, m in enumerate(model.models):
        ch = [k for k, v in CHANNEL_TO_IDX.items() if int(v) == i]
        out[ch[0] if ch else str(i)] = dict(zip(config.feature_cols, [round(float(x), 5) for x in m.coefficients]))
    return out


def train_rf(train_pdf, test_pdf):
    X = train_pdf[config.feature_cols].fillna(0).values
    y = train_pdf[config.label_idx_col].astype(int).values
    rf = RandomForestClassifier(**config.rf_params)
    t0 = time.time()
    rf.fit(X, y)
    print("random forest fit in %.1fs on %s rows" % (time.time() - t0, len(y)))
    Xt = test_pdf[config.feature_cols].fillna(0).values
    probs = rf.predict_proba(Xt)
    pred = rf.classes_[np.argmax(probs, axis=1)]
    metrics = evaluation.evaluate_all(test_pdf[config.label_idx_col].astype(int), pred, probs=probs,
                                      classes=rf.classes_, name="sklearn_rf")
    return rf, metrics, pred


def spark_accuracy(pred_df):
    # accuracy without pulling rows to the driver
    row = pred_df.agg(F.avg((F.col("prediction") == F.col(config.label_idx_col)).cast("double")).alias("acc"),
                      F.count("*").alias("n")).first()
    return float(row["acc"] or 0.0), int(row["n"])


def tune_reg_param(train_df, grid=(0.001, 0.01, 0.1), frac=0.3):
    """Picks regParam on a holdout inside the training sample.

    Args:
        train_df (DataFrame): Training rows (label index + feature columns).
        grid (tuple): regParam values to try.
        frac (float): Share of train_df to use, the full fit is too slow for a grid.

    Returns:
        float: Best regParam.
    """
    sub = train_df.sample(False, frac, seed=config.seed)
    asm = make_assembler()
    tr, va = asm.transform(sub).randomSplit([0.8, 0.2], seed=config.seed)
    tr = tr.cache()
    best, best_acc = config.lr_params["regParam"], -1.0
    for reg in grid:
        m = make_ovr(reg).fit(tr)
        acc, n = spark_accuracy(m.transform(va))
        print("regParam %-6s acc %.4f (%s rows)" % (reg, acc, n))
        if acc > best_acc:
            best, best_acc = reg, acc
    tr.unpersist()
    print("best regParam", best)
    return best


def accuracy_by_period(model, test_df):
    out = {}
    pred = model.transform(make_assembler().transform(test_df))
    for r in pred.groupBy("feat_period").agg(
            F.avg((F.col("prediction") == F.col(config.label_idx_col)).cast("double")).alias("acc")).take(24):
        out[r["feat_period"]] = round(float(r["acc"]), 4)
    print("accuracy by feature period", out)
    return out


def class_weights_note(train_pdf):
    # rf uses balanced_subsample, log what that means for the tiny CALL class
    vc = train_pdf[config.label_idx_col].value_counts(normalize=True).sort_index()
    for idx, share in vc.items():
        print("class %s share %.4f -> weight %.2f" % (idx, share, 1.0 / (len(vc) * share) if share else 0))
    return vc


def save_spark_model(model, path=None):
    path = path or config.ovr_model_path
    model.write().overwrite().save(path)
    print("saved one-vs-rest model to", path)
    return path


def save_rf(rf, path=None, meta=None):
    path = ensure_dir(path or config.rf_pickle_path)
    with open(path, "wb") as fh:
        pickle.dump({"model": rf, "features": list(config.feature_cols), "meta": meta or {}}, fh, protocol=4)
    print("saved random forest to", path)
    return path


def sample_to_pandas(spark_df, max_rows=400000):
    # the driver has 32g, cap the rows we pull
    n = spark_df.count()
    frac = min(1.0, max_rows / float(max(n, 1)))
    cols = ["cust_id", "feat_period", config.label_idx_col] + list(config.feature_cols)
    sub = spark_df.select(*cols) if frac >= 1.0 else spark_df.sample(False, frac, seed=config.seed).select(*cols)
    rows = sub.take(max_rows + 1000)
    return pd.DataFrame([r.asDict() for r in rows], columns=cols)


def training_summary(spark, train_df):
    train_df.createOrReplaceTempView("v_cons_train")
    plist = ",".join("'" + p + "'" for p in config.train_periods)
    return spark.sql(f"""
        SELECT feat_period, next_pref, count(*) AS n
        FROM v_cons_train
        WHERE feat_period IN ({plist})
        GROUP BY feat_period, next_pref
        ORDER BY feat_period, next_pref
    """)


def write_model_card(results, path=None):
    # plain text card that goes into the model governance folder
    path = ensure_dir(path or os.path.join("output", "cons_model_card_" + config.run_date + ".txt"))
    lines = [
        "Consumer channel preference model",
        "run date: " + config.run_date,
        "training periods: " + ", ".join(config.train_periods),
        "spark model: one-vs-rest logistic regression -> " + config.ovr_model_path,
        "challenger: sklearn random forest -> " + config.rf_pickle_path,
        "features (%d): %s" % (len(config.feature_cols), ", ".join(config.feature_cols)),
        "",
    ]
    for name in ("spark_ovr", "sklearn_rf"):
        m = results.get(name)
        if not m:
            continue
        lines.append("%s: accuracy=%.4f f1_macro=%.4f" % (name, m.get("accuracy", 0), m.get("f1_macro", 0)))
    lines.append("")
    lines.append("labels: " + ", ".join(CHANNELS))
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    return path


def main(spark, periods=None, skip_rf=False):
    periods = periods or config.train_periods
    t0 = time.time()

    train_df, test_df = sample_prep.prepare(spark, periods)
    train_df = train_df.cache()
    print("train rows", train_df.count())
    if config.debug:
        training_summary(spark, train_df).show(60, False)

    if "--tune" in sys.argv:
        config.lr_params["regParam"] = tune_reg_param(train_df)

    model, spark_metrics, spark_pred = train_spark(train_df, test_df)
    spark_metrics["by_period"] = accuracy_by_period(model, test_df)
    save_spark_model(model)
    results = {"spark_ovr": spark_metrics}
    plots.plot_confusion(spark_metrics["confusion"], name="cons_confusion_ovr.png")

    if not skip_rf:
        train_pdf = sample_to_pandas(train_df)
        test_pdf = sample_to_pandas(test_df, max_rows=100000)
        class_weights_note(train_pdf)
        rf, rf_metrics, rf_pred = train_rf(train_pdf, test_pdf)
        print("spark / rf agreement on the rf test sample: n/a (different samples)")
        results["sklearn_rf"] = rf_metrics
        plots.plot_rf_importance(list(config.feature_cols), rf.feature_importances_)
        plots.plot_confusion(rf_metrics["confusion"], name="cons_confusion_rf.png", title="Random forest")
        save_rf(rf, meta={"periods": periods, "metrics": rf_metrics, "run_date": config.run_date})

    evaluation.compare_models(results)
    results["coefficients"] = coefficients(model)
    results["secs"] = round(time.time() - t0, 1)
    print("model card", write_model_card(results))
    print("report", evaluation.save_report(results, name="cons_train_" + config.run_date + ".json"))
    train_df.unpersist()
    return results


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=config.memory, total_vcpu=config.vcpu, app_name="channel_cons_train")
    main(spark, skip_rf="--skip-rf" in sys.argv)
    spark.stop()
