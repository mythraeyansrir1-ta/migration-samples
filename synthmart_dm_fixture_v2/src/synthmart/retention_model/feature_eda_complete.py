"""Exploratory checks on the complete retention feature set (all 13 builders joined).

Copy of feature_eda.py trimmed down to the joined set: builds every builder for one date,
joins them like training_dataset.feature_trainingset does and profiles the result.
"""
import os
import sys
import time
import datetime

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, DoubleType

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
except ImportError:  # not on the edge node image
    plt = None

from sparkprofile.create_spark_instance import generate_spark_instance
from synthmart.retention_model.spark_model_config import spark_model_config
from synthmart.retention_model.features import features
from synthmart.retention_model.delta_features import create_delta_features
from synthmart.retention_model.Utils.Impute import impute
from synthmart.retention_model.Utils.monthsix_four import monthsix


# Creating variables
instance = spark_model_config()
data_mart_name = instance.data_mart_name
EDA_OUT = "/home/workbench/retention_eda_complete"
pd.set_option("display.max_columns", 200)
pd.set_option("display.width", 250)


def save_frame(pdf, name):
    # keep a csv of every table for the EDA deck
    try:
        if not os.path.isdir(EDA_OUT):
            os.makedirs(EDA_OUT)
        path = os.path.join(EDA_OUT, name + ".csv")
        pdf.to_csv(path)
        print("saved", path)
        return path
    except OSError as e:
        print("could not save", name, e)
        return None


def null_profile(df):
    """Null count and share per column, one pass over df."""
    total = df.count()
    row = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).toPandas()
    prof = row.T.rename(columns={0: "nulls"})
    prof["null_share"] = prof["nulls"] / float(total) if total else np.nan
    prof = prof.sort_values("null_share", ascending=False)
    print("rows:", total)
    print(prof.head(40))
    return prof


def describe_numeric(df, cols):
    pdf = df.select(cols).describe().toPandas().set_index("summary").T
    for c in pdf.columns:
        pdf[c] = pd.to_numeric(pdf[c], errors="coerce")
    print(pdf)
    return pdf


def top_values(df, col, n=20):
    pdf = df.groupBy(col).count().orderBy(F.desc("count")).limit(n).toPandas()
    print(pdf)
    return pdf


def quantile_table(df, cols, probs=(0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99)):
    qs = df.approxQuantile(cols, list(probs), 0.001)
    pdf = pd.DataFrame(qs, index=cols, columns=["p" + str(int(p * 100)) for p in probs])
    print(pdf)
    return pdf


def label_rate_by(df, col, label="target_label"):
    pdf = (df.groupBy(col)
             .agg(F.count("*").alias("n"), F.avg(F.col(label)).alias("label_rate"))
             .orderBy(col)
             .toPandas())
    print(pdf)
    return pdf


def corr_with_label(df, cols, label="target_label"):
    res = []
    for c in cols:
        try:
            res.append((c, df.stat.corr(c, label)))
        except Exception as e:
            print("corr failed", c, e)
    pdf = pd.DataFrame(res, columns=["feature", "corr"]).sort_values("corr", key=lambda s: s.abs(),
                                                                       ascending=False)
    print(pdf)
    return pdf


def plot_hist(pdf, col, bins=50, title=None):
    if plt is None:
        return None
    fig = plt.figure(figsize=(7, 4))
    plt.hist(pdf[col].dropna(), bins=bins)
    plt.title(title or col)
    plt.show()
    return fig


def build_complete(var):
    """Builds and joins the 13 builder outputs for one date (same order as the training set).

    Args:
        var (str): window date.

    Returns:
        DataFrame: the joined feature set before delta features / imputation.
    """
    n = features()
    steps = [
        ("df1", "bsb_customers"),
        ("df2", "customer_address_change"),
        ("df3", "customer_callcount"),
        ("df4", "customer_dep_sav_tm_attr"),
        ("df5", "customer_digital"),
        ("df6", "customer_dpst_trans"),
        ("df7", "customer_loan_balances"),
        ("df8", "customer_merchant"),
        ("df9", "customer_otherattribute"),
        ("df10", "customer_revenue"),
        ("df11", "customer_snapshotattribute"),
        ("df12", "customer_attribute"),
        ("df13", "customer_lastcr"),
    ]
    frames = {}
    for name, method in steps:
        t0 = time.time()
        df = getattr(n, method)(var)
        df.cache()
        print(name, method, df.count(), "rows,", len(df.columns), "cols, %.1f min" % ((time.time() - t0) / 60))
        frames[name] = df

    final = frames["df1"]
    for name, _ in steps[1:]:
        final = final.join(frames[name], "cust_key", "inner")
    final = final.withColumn("period", F.lit(var))
    print(final.count())
    return final


def eda_complete(var):
    final = build_complete(var)
    cols = [c for c in instance.training_columns if c in final.columns]
    missing = [c for c in instance.training_columns if c not in final.columns]
    print(len(cols), "training columns present,", len(missing), "missing:", missing[:20])
    final = final.select(cols)

    prof = null_profile(final)
    save_frame(prof, "complete_nulls_" + var)

    top_values(final, "target_label")
    for c in instance.ccols:
        label_rate_by(final, c)

    corr = corr_with_label(final, [c for c in instance.ncols if c in final.columns])
    save_frame(corr, "complete_corr_" + var)
    return final


def eda_complete_delta(var):
    final = build_complete(var)
    final = final.select([c for c in instance.training_columns if c in final.columns])
    final = final.withColumn("load_date", F.lit(var))
    data = create_delta_features(final, var)
    print(len(data.columns), "columns after delta features")
    data = impute(data)
    print(len(data.columns), "columns after impute")

    delta_cols = [c for c in data.columns if c.endswith("_avg") or c.endswith("_diff") or c.endswith("_perc")]
    desc = describe_numeric(data, delta_cols[:40])
    save_frame(desc, "complete_delta_" + var)

    corr = corr_with_label(data, instance.ncols)
    save_frame(corr, "complete_delta_corr_" + var)

    pdf = data.select("rev_C0_C1_diff", "target_label").sample(False, 0.01, 42).toPandas()
    plot_hist(pdf, "rev_C0_C1_diff", bins=100, title="revenue change (C0 - C1)")
    return data


def eda_join_loss(var):
    # how many customers each inner join drops (the last call reason join fans out, the rest drop)
    n = features()
    base = n.bsb_customers(var)
    base_cnt = base.count()
    print("population:", base_cnt)
    res = []
    for method in ["customer_address_change", "customer_callcount", "customer_dep_sav_tm_attr",
                   "customer_digital", "customer_dpst_trans", "customer_loan_balances", "customer_merchant",
                   "customer_otherattribute", "customer_revenue", "customer_snapshotattribute",
                   "customer_attribute", "customer_lastcr"]:
        df = getattr(n, method)(var)
        j = base.select("cust_key").join(df, "cust_key", "inner").count()
        res.append((method, j, j - base_cnt))
        print(method, j, j - base_cnt)
    pdf = pd.DataFrame(res, columns=["builder", "rows_after_join", "diff_vs_population"])
    save_frame(pdf, "join_loss_" + var)
    return pdf


def eda_complete_scoring(var):
    """Training vs scoring flavour of the revenue builder for the same date.

    Args:
        var (str): window date.

    Returns:
        pandas.DataFrame: quantiles of rev_1..rev_6 for both purposes.
    """
    n = features()
    rev_cols = ["rev_" + str(i) for i in range(1, 7)]
    train_rev = n.customer_revenue(var, purpose="training")
    score_rev = n.customer_revenue(var, purpose="scoring")
    print("training:", train_rev.count(), len(train_rev.columns), "scoring:", score_rev.count(), len(score_rev.columns))
    print([c for c in train_rev.columns if c not in score_rev.columns])
    q_train = quantile_table(train_rev, rev_cols)
    q_score = quantile_table(score_rev, rev_cols)
    out = q_train.join(q_score, lsuffix="_train", rsuffix="_score")
    save_frame(out, "complete_revenue_purpose_" + var)
    return out


def eda_training_windows(date):
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    res = []
    for dt in instance.new_dates:
        path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
        df = spark.read.parquet(path)
        lbl = df.groupBy("target_label").count().toPandas()
        lbl["dt"] = dt
        res.append(lbl)
        print(dt, df.count(), len(df.columns))
    out = pd.concat(res)
    print(out.pivot(index="dt", columns="target_label", values="count"))
    save_frame(out, "complete_label_balance_" + str(date))
    return out


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    var = "2023-05-31"
    tw_mon = list(monthsix(var, "none").keys())
    print(tw_mon)
    eda_complete(var)
    # eda_complete_delta(var)
    # eda_join_loss(var)
    # eda_complete_scoring(var)
    # eda_training_windows("2025-08-01")
