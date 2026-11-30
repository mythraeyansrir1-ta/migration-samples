import os, copy, time
import sys
import json
import itertools

import numpy as np
import pandas as pd

from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator

from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import roc_auc_score, f1_score
from sklearn.model_selection import train_test_split

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.Utils.session_init import session_init
from synthmart.ml_model.Utils.dates import to_period
from synthmart.ml_model.training.train_attrition_model import (
    load_training_frame,
    resolve_feature_columns,
    drop_constant_columns,
    fill_numeric_nulls,
    build_feature_stages,
    build_evaluators,
    make_pipeline,
)
from synthmart.ml_model.tuning import param_grids as pg

# Creating variables
cfg = spark_model_config
LABEL = cfg.label_col
SEED = config.SEED
OUT_DIR = "output/tuning"


def sample_for_tuning(df, fraction=pg.TUNING_SAMPLE_FRACTION):
    # keep all positives, sample negatives
    return df.sampleBy(LABEL, fractions={0: fraction, 1: min(1.0, fraction * 3)}, seed=SEED)


def spark_param_grid(estimator, grid_dict):
    builder = ParamGridBuilder()
    for name, values in grid_dict.items():
        builder = builder.addGrid(getattr(estimator, name), values)
    grid = builder.build()
    print("spark grid size:", len(grid))
    return grid


def _base_gbt():
    # one place for the fixed GBT settings (CV and random search both start from it)
    return GBTClassifier(labelCol=LABEL, featuresCol="features", seed=SEED, maxBins=64, cacheNodeIds=True)


def run_gbt_cv(train, stages, auc_eval):
    gbt = _base_gbt()
    pipeline = make_pipeline(stages, gbt)
    grid = spark_param_grid(gbt, pg.GBT_GRID)
    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=grid,
        evaluator=auc_eval,
        numFolds=pg.CV_FOLDS,
        parallelism=pg.PARALLELISM,
        seed=SEED,
    )
    t0 = time.time()
    cv_model = cv.fit(train)
    print("CV took %.1f min" % ((time.time() - t0) / 60))
    return cv_model, grid


def cv_results_table(cv_model, grid):
    rows = []
    for params, metric in zip(grid, cv_model.avgMetrics):
        r = {p.name: v for p, v in params.items()}
        r["avg_auc"] = metric
        rows.append(r)
    pdf = pd.DataFrame(rows).sort_values("avg_auc", ascending=False)
    os.makedirs(OUT_DIR, exist_ok=True)
    pdf.to_csv(os.path.join(OUT_DIR, "gbt_cv_results.csv"), index=False)
    print(pdf.head(10))
    return pdf


def best_params_from_cv(cv_model):
    best = cv_model.bestModel.stages[-1]
    out = {}
    for name in pg.GBT_GRID:
        try:
            out[name] = best.getOrDefault(best.getParam(name))
        except Exception:
            out[name] = None
    print("best GBT params:", out)
    return out


def sklearn_manual_grid(pdf, feats):
    """GridSearch-style loop for the sklearn RF (GridSearchCV ran out of memory with n_jobs=-1).

    Args:
        pdf (pandas.DataFrame): Training rows.
        feats (list): Feature columns.

    Returns:
        pandas.DataFrame: One row per combination with AUC and F1.
    """
    X = pdf[feats].values
    y = pdf[LABEL].values
    X_tr, X_va, y_tr, y_va = train_test_split(X, y, test_size=0.3, stratify=y, random_state=SEED)
    keys = list(pg.SK_RF_GRID.keys())
    results = []
    for combo in itertools.product(*[pg.SK_RF_GRID[k] for k in keys]):
        params = dict(zip(keys, combo))
        t0 = time.time()
        rf = RandomForestClassifier(n_jobs=8, random_state=SEED, class_weight="balanced_subsample", **params)
        rf.fit(X_tr, y_tr)
        p = rf.predict_proba(X_va)[:, 1]
        res = dict(params)
        res["auc"] = roc_auc_score(y_va, p)
        res["f1"] = f1_score(y_va, (p >= 0.5).astype(int))
        res["secs"] = round(time.time() - t0, 1)
        results.append(res)
        print(res)
    out = pd.DataFrame(results).sort_values("auc", ascending=False)
    os.makedirs(OUT_DIR, exist_ok=True)
    out.to_csv(os.path.join(OUT_DIR, "sk_rf_grid.csv"), index=False)
    return out


def previous_tuning_rows(spark):
    # how many customers per period the last tuning sample had (for the doc)
    return spark.sql(f"""
        SELECT period, count(*) AS n, sum(attrition_flag) AS pos
        FROM SYNTH_FEATURES.ftr_model_input
        WHERE period IN ('{to_period(cfg.training_dates[0])}', '{to_period(cfg.training_dates[-1])}')
        GROUP BY period
    """)


def train_valid_split(df, frac=0.8):
    tr, va = df.randomSplit([frac, 1 - frac], seed=SEED)
    va = va.cache()
    print("random search split: train", tr.count(), "valid", va.count())
    return tr, va


def random_search_gbt(train, valid, stages, auc_eval, n_iter=8):
    """Random search over a wider GBT space than the CV grid (one fit per draw, no folds).

    Args:
        train (DataFrame): Training rows.
        valid (DataFrame): Validation rows.
        stages (list): Feature stages from build_feature_stages.
        auc_eval: BinaryClassificationEvaluator.
        n_iter (int): Number of random draws.

    Returns:
        pandas.DataFrame: One row per draw sorted by validation AUC.
    """
    rng = np.random.RandomState(SEED)
    base = _base_gbt()
    results = []
    for i in range(n_iter):
        params = {
            "maxDepth": int(rng.choice([3, 4, 5, 6, 7, 8])),
            "maxIter": int(rng.choice([30, 50, 70, 90])),
            "stepSize": float(rng.choice([0.03, 0.05, 0.08, 0.1, 0.15])),
            "subsamplingRate": float(rng.choice([0.6, 0.7, 0.8, 1.0])),
        }
        est = base.copy()
        for k, v in params.items():
            est = est.set(est.getParam(k), v)
        t0 = time.time()
        model = make_pipeline(stages, est).fit(train)
        auc = auc_eval.evaluate(model.transform(valid))
        params["valid_auc"] = auc
        params["secs"] = round(time.time() - t0, 1)
        results.append(params)
        print("draw %d: %s" % (i, params))
    out = pd.DataFrame(results).sort_values("valid_auc", ascending=False)
    os.makedirs(OUT_DIR, exist_ok=True)
    out.to_csv(os.path.join(OUT_DIR, "gbt_random_search.csv"), index=False)
    return out


def plot_grid_heatmap(pdf, x="maxDepth", y="stepSize", value="avg_auc", out_name="gbt_cv_heatmap.png"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    if pdf is None or not len(pdf) or x not in pdf or y not in pdf:
        return None
    piv = pdf.groupby([y, x])[value].max().unstack(x)
    fig, ax = plt.subplots(figsize=(6, 4))
    im = ax.imshow(piv.values, cmap="viridis", aspect="auto")
    ax.set_xticks(range(len(piv.columns)))
    ax.set_xticklabels(piv.columns)
    ax.set_yticks(range(len(piv.index)))
    ax.set_yticklabels(piv.index)
    ax.set_xlabel(x)
    ax.set_ylabel(y)
    for i in range(piv.shape[0]):
        for j in range(piv.shape[1]):
            v = piv.values[i, j]
            if v == v:
                ax.text(j, i, "%.3f" % v, ha="center", va="center", fontsize=7, color="white")
    fig.colorbar(im)
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, out_name)
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def sklearn_results_summary(grid_df):
    # marginal effect of each parameter (mean AUC per value)
    for k in pg.SK_RF_GRID:
        if k in grid_df:
            print(grid_df.groupby(k)["auc"].agg(["mean", "max", "count"]))


# TrainValidationSplit was tried instead of the 3 fold CV (2024-09): 3x faster, picked the same
# maxDepth/stepSize but a different maxIter every run -> back to CV
# from pyspark.ml.tuning import TrainValidationSplit
# tvs = TrainValidationSplit(estimator=pipeline, estimatorParamMaps=grid, evaluator=auc_eval,
#                            trainRatio=0.8, parallelism=4, seed=SEED)
# tvs_model = tvs.fit(train)
# print(list(zip(tvs_model.validationMetrics, grid)))


def early_stopping_curve(train, valid, stages, auc_eval, iters=(10, 20, 40, 60, 80, 100)):
    # validation AUC by number of boosting rounds (spark GBT has no early stopping in this version)
    feat_model = make_pipeline(stages[:-1], stages[-1]).fit(train)
    tr_f = feat_model.transform(train).select(LABEL, "features").cache()
    va_f = feat_model.transform(valid).select(LABEL, "features")
    print("rows for the curve:", tr_f.count())
    rows = []
    for n in iters:
        est = _base_gbt().setMaxIter(n).setMaxDepth(5).setStepSize(0.08)
        m = est.fit(tr_f)
        auc = auc_eval.evaluate(m.transform(va_f))
        rows.append((n, auc))
        print("maxIter=%d valid auc=%.4f" % (n, auc))
    tr_f.unpersist()
    curve = pd.DataFrame(rows, columns=["maxIter", "valid_auc"])
    os.makedirs(OUT_DIR, exist_ok=True)
    curve.to_csv(os.path.join(OUT_DIR, "gbt_iter_curve.csv"), index=False)
    return curve


def plot_curve(curve, out_name="gbt_iter_curve.png"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.plot(curve["maxIter"], curve["valid_auc"], marker="o")
    ax.set_xlabel("maxIter")
    ax.set_ylabel("validation AUC")
    ax.grid(True, alpha=0.3)
    path = os.path.join(OUT_DIR, out_name)
    fig.savefig(path, dpi=110)
    plt.close(fig)
    return path


def best_iter(curve, tol=0.001):
    # smallest maxIter within tol of the best AUC
    best = curve["valid_auc"].max()
    ok = curve[curve["valid_auc"] >= best - tol]
    return int(ok["maxIter"].min())


def compare_with_current_config(best_spark):
    """Prints the tuned GBT params next to the ones in config.spark_model_config.

    Args:
        best_spark (dict): Output of best_params_from_cv.

    Returns:
        dict: param -> (config value, tuned value) for params that differ.
    """
    diff = {}
    for k, v in (best_spark or {}).items():
        cur = cfg.gbt_params.get(k)
        if cur != v:
            diff[k] = (cur, v)
            print("%-18s config=%s tuned=%s" % (k, cur, v))
    if not diff:
        print("tuned GBT params match the config")
    return diff


def estimate_runtime(grid_dict, folds, secs_per_fit=420.0, parallelism=pg.PARALLELISM):
    # rough wall clock estimate printed before starting (the 2023 full grid ran 31 hours)
    fits = pg.grid_size(grid_dict) * folds
    hours = fits * secs_per_fit / 3600.0 / max(1, parallelism)
    print("about %d fits, ~%.1f hours with parallelism %d" % (fits, hours, parallelism))
    return hours


def write_best(best_spark, best_sk):
    os.makedirs(OUT_DIR, exist_ok=True)
    out = os.path.join(OUT_DIR, "best_params.json")
    with open(out, "w") as fh:
        json.dump({"gbt": best_spark, "sk_rf": best_sk}, fh, indent=1, default=str)
    print("best params ->", out, "(copy into config.spark_model_config by hand)")
    return out


def main(spark: SparkSession, run_spark=True, run_sklearn=True):

    pg.describe(pg.GBT_GRID, "GBT")
    pg.describe(pg.SK_RF_GRID, "sklearn RF")
    estimate_runtime(pg.GBT_GRID, pg.CV_FOLDS)

    df = load_training_frame(spark, list(cfg.training_dates))
    numeric_cols, categorical_cols = resolve_feature_columns(df)
    numeric_cols = drop_constant_columns(df, numeric_cols)
    df = fill_numeric_nulls(df, numeric_cols)

    tune_df = sample_for_tuning(df).cache()
    print("tuning rows:", tune_df.count())

    previous_tuning_rows(spark).show()

    best_spark, best_sk = {}, {}

    if run_spark:
        stages, _ = build_feature_stages(numeric_cols, categorical_cols, top_k=30)
        auc_eval, _ = build_evaluators()
        cv_model, grid = run_gbt_cv(tune_df, stages, auc_eval)
        cv_results_table(cv_model, grid)
        plot_grid_heatmap(pd.read_csv(os.path.join(OUT_DIR, "gbt_cv_results.csv")))
        best_spark = best_params_from_cv(cv_model)
        compare_with_current_config(best_spark)
        if os.getenv("SYNTH_RANDOM_SEARCH", "0") == "1":
            tr, va = train_valid_split(tune_df)
            rs = random_search_gbt(tr, va, stages, auc_eval)
            print(rs.head())
            curve = early_stopping_curve(tr, va, stages, auc_eval)
            plot_curve(curve)
            print("smallest good maxIter:", best_iter(curve))
            va.unpersist()

    if run_sklearn:
        feats = [c for c in cfg.sklearn_feature_cols if c in tune_df.columns]
        pdf = tune_df.select(LABEL, *feats).fillna(0.0).toPandas()
        grid_df = sklearn_manual_grid(pdf, feats)
        sklearn_results_summary(grid_df)
        best_sk = grid_df.iloc[0].to_dict() if len(grid_df) else {}

    write_best(best_spark, best_sk)
    tune_df.unpersist()
    df.unpersist()
    return best_spark, best_sk


if __name__ == "__main__":
    spark = session_init()
    main(spark, run_spark="--sklearn-only" not in sys.argv, run_sklearn="--spark-only" not in sys.argv)
    spark.stop()
