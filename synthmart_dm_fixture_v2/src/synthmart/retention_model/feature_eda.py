"""Exploratory checks on the retention features, one function per builder.

Started as a notebook (Retention_EDA.ipynb) and was exported so it can run on the cluster.
Everything here reads through synthmart.retention_model.features, so the numbers match what the
training and scoring sets see. Results are printed and dropped as csv under /home/workbench.
"""
import os
import sys
import time
import datetime

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from pyspark.sql.window import Window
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
from synthmart.retention_model.Utils.monthsix_four import monthsix, monthsix_four
from synthmart.retention_model.Utils.Session_init import session_init


# Creating variables
instance = spark_model_config()
data_mart_name = instance.data_mart_name
EDA_OUT = "/home/workbench/retention_eda"
pd.set_option("display.max_columns", 200)
pd.set_option("display.width", 250)


# ------------------------------------------------------------------------------------------
# generic helpers
# ------------------------------------------------------------------------------------------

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


def zero_share(df, cols):
    total = df.count()
    row = df.agg(*[F.sum(F.when(F.col(c) == 0, 1).otherwise(0)).alias(c) for c in cols]).toPandas()
    out = (row.T / float(total)).rename(columns={0: "zero_share"})
    print(out)
    return out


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


def plot_line(pdf, x, ys, title):
    if plt is None:
        return None
    fig = plt.figure(figsize=(8, 4))
    for y in ys:
        plt.plot(pdf[x], pdf[y], marker="o", label=y)
    plt.legend()
    plt.title(title)
    plt.show()
    return fig


def monthly_means(df, stems, months, title):
    # mean of <stem><m> for every m, one row per month index
    aggs = [F.avg(F.col(s + str(m))).alias(s + str(m)) for s in stems for m in months]
    row = df.agg(*aggs).toPandas().iloc[0]
    out = pd.DataFrame({"month": list(months)})
    for s in stems:
        out[s] = [row[s + str(m)] for m in months]
    print(out)
    plot_line(out, "month", stems, title)
    return out


# ------------------------------------------------------------------------------------------
# builder by builder
# ------------------------------------------------------------------------------------------

def eda_population(n, var):
    pop = n.bsb_customers(var)
    print("population:", pop.count())
    dupes = pop.groupBy("cust_key").count().filter(F.col("count") > 1)
    print("duplicate cust_key:", dupes.count())
    prof = null_profile(pop)
    save_frame(prof, "population_nulls_" + var)
    acct = n.cust_account_no(var)
    print("accounts:", acct.count())
    top_values(acct, "ra_prodcode")
    return pop


def eda_address_change(n, var):
    df = n.customer_address_change(var)
    cols = ["addresschange" + str(i) for i in range(1, 7)]
    sums = df.agg(*[F.sum(c).alias(c) for c in cols]).toPandas()
    print(sums)
    anychg = df.withColumn("any_change", F.greatest(*[F.col(c) for c in cols]))
    top_values(anychg, "any_change")
    save_frame(sums, "address_change_" + var)
    return df


def eda_callcount(n, var):
    # call counts cover the last 6 months of the call centre data
    df = n.customer_callcount(var)
    pdf = top_values(df, "callcount", n=30)
    quantile_table(df, ["callcount"])
    save_frame(pdf, "callcount_" + var)
    return df


def eda_lastcr(n, var):
    df = n.customer_lastcr(var)
    print("rows:", df.count(), "customers:", df.select("cust_key").distinct().count())
    fan = df.groupBy("cust_key").count().filter(F.col("count") > 1)
    print("customers with more than one last reason:", fan.count())
    cat = top_values(df, "callcategory", n=25)
    rsn = top_values(df, "callreason", n=40)
    save_frame(cat, "lastcr_category_" + var)
    save_frame(rsn, "lastcr_reason_" + var)
    return df


def eda_dep_sav_tm(n, var):
    df = n.customer_dep_sav_tm_attr(var)
    print(len(df.columns), "columns")
    describe_numeric(df, ["DD_dpm_balcur", "TD_dpm_balcur", "TI_dpm_balcur",
                          "DD_dpm_nsfitems", "DD_dpm_odcount"])
    for prod in ["DD", "TD", "TI"]:
        monthly_means(df, [prod + "_ls_dpm_balavg_"], range(1, 13), prod + " average balance by recency")
    zs = zero_share(df, ["DD_dpm_balcur", "TD_dpm_balcur", "TI_dpm_balcur"])
    save_frame(zs, "dep_sav_tm_zero_" + var)
    return df


def eda_loan(n, var):
    df = n.customer_loan_balances(var)
    cols = ["curr_bal_ln"] + ["ls_out_prn_bal_" + str(i) for i in range(1, 13)]
    describe_numeric(df, cols)
    monthly_means(df, ["ls_out_prn_bal_"], range(1, 13), "loan principal by recency")
    print("customers with a loan:", df.filter(F.col("curr_bal_ln") > 0).count())
    return df


def eda_digital(n, var):
    df = n.customer_digital(var)
    cnt_cols = [c for c in df.columns if "_cnt_" in c]
    amt_cols = [c for c in df.columns if "_amt_" in c]
    lst_cols = [c for c in df.columns if "lst" in c]
    print(len(cnt_cols), len(amt_cols), len(lst_cols))
    desc = describe_numeric(df, cnt_cols)
    save_frame(desc, "digital_counts_" + var)
    zero_share(df, cnt_cols)
    for c in lst_cols:
        print(c, df.agg(F.min(c), F.max(c)).collect()[0])
    return df


def eda_dpst_trans(n, var):
    t0 = time.time()
    df = n.customer_dpst_trans(var)
    print("deposit transactions built in %.1f min" % ((time.time() - t0) / 60))
    monthly_means(df, ["ods_tramt", "ods_trcnt"], range(6), "transactions, 0 = oldest month")
    channels = ["ach", "teller", "zelle", "atm", "ach_trfr", "inte_trfr", "wire", "elec"]
    stems = [ch + "_debit" for ch in channels]
    mm = monthly_means(df, stems, range(6), "debits by channel")
    save_frame(mm, "dpst_trans_debits_" + var)
    zero_share(df, ["ods_tramt5", "ods_trcnt5", "card_pin_debit5"])
    return df


def eda_merchant(n, var):
    df = n.customer_merchant(var)
    top_values(df, "merchant_services")
    top_values(df, "merchant_accounts")
    return df


def eda_otherattribute(n, var):
    df = n.customer_otherattribute(var)
    for c in ["lifestage", "affluence"]:
        pdf = top_values(df, c)
        save_frame(pdf, c + "_" + var)
    quantile_table(df, ["spending_velocity"])
    return df


def eda_revenue(n, var, purpose="training"):
    df = n.customer_revenue(var, purpose=purpose)
    rev_cols = [c for c in df.columns if c.startswith("rev_")]
    describe_numeric(df, rev_cols)
    if purpose == "training":
        top_values(df, "target_label")
        quantile_table(df, ["per_dec", "avg_bck", "avg_fwd"])
        pdf = df.select("per_dec").sample(False, 0.01, 42).toPandas()
        plot_hist(pdf, "per_dec", bins=100, title="percent decline in revenue")
        # how many label=1 come from customers with tiny revenue
        small = df.filter((F.col("target_label") == 1) & (F.col("avg_bck") < 5)).count()
        print("label 1 with avg_bck < 5:", small)
    else:
        quantile_table(df, ["avg_bck"])
    return df


def eda_snapshot(n, var):
    df = n.customer_snapshotattribute(var)
    ind_cols = [c for c in df.columns if "ind" in c]
    total = df.count()
    row = df.agg(*[F.sum(F.when(F.col(c) == "Y", 1).otherwise(0)).alias(c) for c in ind_cols]).toPandas()
    shares = (row.T / float(total)).rename(columns={0: "share_Y"}).sort_values("share_Y")
    print(shares)
    save_frame(shares, "snapshot_flags_" + var)
    for c in ["cust_type", "lifestyle_segment", "value_segment"]:
        top_values(df, c)
    return df


def eda_attribute(n, var):
    df = n.customer_attribute(var)
    describe_numeric(df, ["relationship_age", "last_acct_open_dt"] +
                     ["no_of_products_" + str(i) for i in range(1, 7)])
    monthly_means(df, ["no_of_products_"], range(1, 7), "products held by month")
    return df


# ------------------------------------------------------------------------------------------
# training set level
# ------------------------------------------------------------------------------------------

def eda_final_set(date, dates=None):
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    dates = dates or instance.new_dates
    res = []
    for dt in dates:
        path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
        df = spark.read.parquet(path)
        lbl = df.groupBy("target_label").count().toPandas()
        lbl["dt"] = dt
        res.append(lbl)
        print(dt, df.count(), len(df.columns))
    out = pd.concat(res)
    print(out.pivot(index="dt", columns="target_label", values="count"))
    save_frame(out, "label_balance_" + str(date))
    return out


def eda_label_correlation(date, dt):
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
    df = spark.read.parquet(path)
    corr = corr_with_label(df, instance.ncols, "target_label")
    save_frame(corr, "corr_" + str(dt))
    for c in instance.ccols:
        label_rate_by(df, c, "target_label")
    return corr


def eda_delta(date, dt):
    # perc columns are null when the base quarter is 0 (division by zero), check how often
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_ADDEDDELTA_" + str(date) + "/" + str(dt) + ".parquet"
    df = spark.read.parquet(path)
    perc = [c for c in df.columns if c.endswith("_perc")]
    print(len(perc), "perc columns")
    prof = null_profile(df.select(perc))
    save_frame(prof, "delta_perc_nulls_" + str(dt))
    return prof


def eda_delta_inline(n, var):
    # same as eda_delta but builds the delta features from scratch for one builder
    df = n.customer_dep_sav_tm_attr(var)
    df = df.withColumn("load_date", F.lit(var))
    data = create_delta_features(df, var)
    data = impute(data)
    q_cols = [c for c in data.columns if "_avg" in c and c.startswith("DD_")]
    describe_numeric(data, q_cols[:12])
    return data


def binned_label_rate(df, col, label="target_label", bins=10):
    """Label rate by quantile bin of a numeric feature (bin -1 = null)."""
    probs = [i / float(bins) for i in range(1, bins)]
    cuts = sorted(set(df.approxQuantile(col, probs, 0.01)))
    expr = F.when(F.col(col).isNull(), F.lit(-1))
    for i, c in enumerate(cuts):
        expr = expr.when(F.col(col) <= c, F.lit(i))
    expr = expr.otherwise(F.lit(len(cuts)))
    pdf = (df.withColumn("bin", expr)
             .groupBy("bin")
             .agg(F.count("*").alias("n"), F.avg(label).alias("label_rate"),
                  F.min(col).alias("min_" + col), F.max(col).alias("max_" + col))
             .orderBy("bin")
             .toPandas())
    print(col)
    print(pdf)
    return pdf


def eda_binned(date, dt):
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
    df = spark.read.parquet(path).cache()
    out = []
    for c in instance.ncols:
        try:
            pdf = binned_label_rate(df, c)
            pdf["feature"] = c
            out.append(pdf.rename(columns={"min_" + c: "bin_min", "max_" + c: "bin_max"}))
        except Exception as e:
            print("binning failed", c, e)
    res = pd.concat(out) if out else pd.DataFrame()
    save_frame(res, "binned_label_rate_" + str(dt))
    return res


def eda_window_stability(date, dates=None):
    # mean of every model input per training window; a big jump means a source changed
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    dates = dates or instance.new_dates
    rows = []
    for dt in dates:
        path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
        df = spark.read.parquet(path)
        row = df.agg(*[F.avg(c).alias(c) for c in instance.ncols]).toPandas().iloc[0].to_dict()
        row["dt"] = dt
        rows.append(row)
    pdf = pd.DataFrame(rows).set_index("dt").T
    pdf["max_rel_change"] = (pdf.max(axis=1) - pdf.min(axis=1)) / pdf.abs().mean(axis=1)
    pdf = pdf.sort_values("max_rel_change", ascending=False)
    print(pdf)
    save_frame(pdf, "window_stability_" + str(date))
    return pdf


def eda_outliers(date, dt, factor=10):
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
    df = spark.read.parquet(path)
    q = quantile_table(df, instance.ncols, probs=(0.5, 0.99))
    res = []
    total = df.count()
    for c in instance.ncols:
        p99 = q.loc[c, "p99"]
        if p99 is None or p99 <= 0:
            continue
        n_out = df.filter(F.col(c) > p99 * factor).count()
        res.append((c, p99, n_out, n_out / float(total)))
    pdf = pd.DataFrame(res, columns=["feature", "p99", "n_above", "share_above"])
    print(pdf.sort_values("n_above", ascending=False))
    save_frame(pdf, "outliers_" + str(dt))
    return pdf


def eda_overlap(date, dates=None):
    # customers present in more than one training window (why featureset_sampling anti-joins)
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    dates = dates or instance.new_dates
    keys = None
    for dt in dates:
        path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
        k = spark.read.parquet(path).select("cust_key", "target_label").withColumn("dt", F.lit(dt))
        keys = k if keys is None else keys.union(k)
    per_cust = keys.groupBy("cust_key").agg(F.countDistinct("dt").alias("windows"),
                                            F.max("target_label").alias("ever_1"))
    pdf = per_cust.groupBy("windows", "ever_1").count().orderBy("windows", "ever_1").toPandas()
    print(pdf)
    save_frame(pdf, "window_overlap_" + str(date))
    return pdf


def eda_score_vs_train(date, dt):
    """Compares the latest scored inputs in the final table with one training window.

    Args:
        date (str): training run date (FD_RET_IMPUTED_<date>).
        dt (str): training window to compare with.

    Returns:
        pandas.DataFrame: mean per feature for both sides.
    """
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    path = "/tables/" + data_mart_name + "/RETAIN/FD_RET_IMPUTED_" + str(date) + "/" + str(dt) + ".parquet"
    train = spark.read.parquet(path)
    score = spark.sql("""select * from synth_mart.cust_retention_scoring
                         where business_date = (select max(business_date) from synth_mart.cust_retention_scoring)""")
    lower = {c.lower(): c for c in train.columns}
    cols = [c for c in instance.ncols if c.lower() in [s.lower() for s in score.columns]]
    t = train.agg(*[F.avg(lower[c.lower()]).alias(c) for c in cols]).toPandas().iloc[0]
    s = score.agg(*[F.avg(c.lower()).alias(c) for c in cols]).toPandas().iloc[0]
    pdf = pd.DataFrame({"train_mean": t, "score_mean": s})
    pdf["ratio"] = pdf["score_mean"] / pdf["train_mean"]
    print(pdf)
    save_frame(pdf, "score_vs_train_" + str(dt))
    return pdf


# ---- old notebook cells, kept for reference ----
# spark = launch_spark(1000, 100)
# n = features()
# df = n.customer_dep_sav_tm_attr("2023-05-31")
# df.select("DD_dpm_balcur").summary().show()
# pdf = df.select("DD_ls_dpm_balavg_1", "DD_ls_dpm_balavg_2", "DD_ls_dpm_balavg_3").toPandas()
# pdf.hist(bins=100)
# df2 = n.customer_revenue("2023-05-31")
# df2.groupBy("target_label").count().show()
# df2.filter("per_dec >= 70").select("rev_1", "rev_2", "rev_3", "rev_4", "rev_5", "rev_6",
#                                    "rev_7", "rev_8", "rev_9", "rev_10", "avg_bck", "avg_fwd").show(50)
# df3 = n.customer_dpst_trans("2023-05-31")
# df3.select([c for c in df3.columns if c.startswith("ods_")]).summary().show()


# def eda_communication(n, var):
#     # customer communication builder was dropped from the model
#     df = n.customer_communication(var)
#     top_values(df, "comm_channel")
#     top_values(df, "comm_optout")
#     return df


def run_all(var):
    t0 = time.time()
    n = features()
    steps = [
        ("population", eda_population),
        ("address_change", eda_address_change),
        ("callcount", eda_callcount),
        ("lastcr", eda_lastcr),
        ("dep_sav_tm", eda_dep_sav_tm),
        ("loan", eda_loan),
        ("digital", eda_digital),
        ("dpst_trans", eda_dpst_trans),
        ("merchant", eda_merchant),
        ("otherattribute", eda_otherattribute),
        ("revenue", eda_revenue),
        ("snapshot", eda_snapshot),
        ("attribute", eda_attribute),
    ]
    for name, fn in steps:
        t1 = time.time()
        print("=" * 30, name, "=" * 30)
        try:
            fn(n, var)
        except Exception as e:
            print("EDA step failed:", name, e)
        print(name, "took %.1f min" % ((time.time() - t1) / 60))
    print("all EDA took %.1f min" % ((time.time() - t0) / 60))


if __name__ == "__main__":
    spark = generate_spark_instance(total_memory=100, total_vcpu=5)
    var = "2023-05-31"
    tw_mon = list(monthsix(var, "none").keys())
    print(tw_mon)
    print(monthsix_four(var, "rev_"))
    run_all(var)
    # eda_final_set("2025-08-01")
    # eda_label_correlation("2025-08-01", "2025-08-01")
    # eda_delta("2025-08-01", "2025-08-01")
