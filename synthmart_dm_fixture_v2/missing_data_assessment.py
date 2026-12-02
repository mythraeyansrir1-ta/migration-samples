#!/usr/bin/env python3
# Missing data assessment
#
# Null / blank / sentinel profile for every column of the tables in a layer (or one table),
# for one partition. Writes output/missing_data_assessment_<date>.csv and a per-table summary.
#
#   python3 missing_data_assessment.py --layer SYNTH_FEATURES --period 202507
#   python3 missing_data_assessment.py --table SYNTH_CORE.core_customer_dim
#   python3 missing_data_assessment.py --parquet_area MODEL_INPUT --run_date 2025-07-27
#
# TODO: hook into monitoring.alerting once the thresholds are agreed (they never were)

import os, sys, time
import argparse
import csv
import datetime
import json
from collections import OrderedDict, defaultdict

import numpy as np
import pandas as pd

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import NumericType, StringType, DateType, TimestampType, DecimalType

from sparkprofile import generate_spark_instance
from lakeio.get_schema import load_catalog, get_partition_columns
from synthmart.data_engineering.utils import period_from_date, date_minus_days, timed
from synthmart.ml_model.config import data_mart_name

# Creating variables
RUN_DATE = "2025-07-27"
PERIOD = "202507"
BUSINESS_DATE = "2025-07-25"
OUTPUT_DIR = "output"

# column is "mostly missing" above this, flagged red in the summary
HIGH_MISSING = 0.50
WARN_MISSING = 0.05
SAMPLE_FRACTION = 1.0
# SAMPLE_FRACTION = 0.1   # raw txn tables are too big for a full scan in dev

# sentinel values the upstream feeds use instead of NULL
SENTINELS = {
    "birth_dt": ["1900-01-01", "9999-12-31"],
    "close_dt": ["9999-12-31"],
    "assign_end_dt": ["9999-12-31"],
    "zip5": ["00000", "99999"],
    "bureau_score": [0, 999],
    "segment_cd": ["UNK", "XX", "N/A"],
    "region_cd": ["UNK"],
    "branch_id": ["0000"],
    "currency_cd": ["XXX"],
}

# bureau feed: score 0 means "no hit", which is missing for modelling purposes
BUREAU_TABLE = "SYNTH_RAW.raw_credit_bureau"
BUREAU_NO_HIT = 0

# columns we expect to be sparse by design, reported but not flagged
EXPECTED_SPARSE = {
    "close_dt", "assign_end_dt", "last_login_dt", "merchant_cat", "second_channel",
    "session_id", "device_type", "insight_txt",
}

# key columns must never be missing, whatever the layer
REQUIRED_COLUMNS = {
    "cust_id": 0.0,
    "acct_id": 0.0,
    "a_user_id": 0.001,     # unassigned customers are allowed in the RM extracts, a handful
    "txn_id": 0.0,
    "event_id": 0.0,
    "branch_id": 0.0005,
    "product_cd": 0.0,
    "model_nm": 0.0,
    "feature_nm": 0.0,
}

# old run dates people profiled for the 2024 data quality review
# DQ_REVIEW_DATES = [
#     "2024-09-29",
#     "2024-10-27",
#     "2024-11-24",
#     "2024-12-29",
# ]
# DQ_REVIEW_PERIODS = ["202409", "202410", "202411", "202412"]

LAYERS = ["SYNTH_RAW", "SYNTH_STAGE", "SYNTH_CORE", "SYNTH_FEATURES", "SYNTH_MART", "SYNTH_AUDIT"]


def partition_value(part_col, run_date, period, business_date):
    # which partition value to use for a partition column name
    if part_col in ("period", "snapshot_month", "txn_month"):
        return period
    if part_col in ("business_date", "event_date"):
        return business_date
    if part_col in ("run_date", "load_date"):
        return run_date
    return None


def tables_for_layer(layer):
    cat = load_catalog()
    out = []
    for qn, row in sorted(cat.items()):
        if row["database"].upper() == layer.upper():
            out.append(row["qualified_name"])
    return out


def build_parquet_path(area, run_date, period):
    return "/tables/" + str(data_mart_name) + "/" + area + "/FD_" + area + "_" + str(run_date) + "/" + str(period) + ".parquet"


def read_partition(spark, tbl, run_date, period, business_date):
    parts = get_partition_columns(tbl)
    if not parts:
        return spark.table(tbl), None
    pcol = parts[0]
    pval = partition_value(pcol, run_date, period, business_date)
    if pval is None:
        print("   don't know which partition to use for", pcol, "- reading everything")
        return spark.table(tbl), None
    df = spark.sql(f"SELECT * FROM {tbl} WHERE {pcol} = '{pval}'")
    return df, "%s=%s" % (pcol, pval)


def missing_exprs(df, cols):
    # one aggregation for all the columns: nulls, NaN, blanks, sentinels
    exprs = []
    types = dict((f.name, f.dataType) for f in df.schema.fields)
    for c in cols:
        dt = types[c]
        col = F.col(c)
        exprs.append(F.sum(F.when(col.isNull(), 1).otherwise(0)).alias(c + "__null"))
        if isinstance(dt, NumericType) and not isinstance(dt, DecimalType):
            exprs.append(F.sum(F.when(F.isnan(col), 1).otherwise(0)).alias(c + "__nan"))
        if isinstance(dt, StringType):
            exprs.append(F.sum(F.when(F.trim(col) == "", 1).otherwise(0)).alias(c + "__blank"))
        if c in SENTINELS:
            vals = SENTINELS[c]
            exprs.append(F.sum(F.when(col.cast("string").isin([str(v) for v in vals]), 1).otherwise(0))
                         .alias(c + "__sentinel"))
        exprs.append(F.approx_count_distinct(col).alias(c + "__distinct"))
    exprs.append(F.count(F.lit(1)).alias("__rows"))
    return exprs


@timed
def profile_table(spark, df, tbl, part_label, sample_fraction=SAMPLE_FRACTION):
    if sample_fraction < 1.0:
        df = df.sample(False, sample_fraction, seed=7)
    cols = [c for c in df.columns]
    agg = df.agg(*missing_exprs(df, cols)).collect()[0].asDict()
    n = agg["__rows"] or 0
    rows = []
    types = dict(df.dtypes)
    for c in cols:
        nulls = agg.get(c + "__null") or 0
        nans = agg.get(c + "__nan") or 0
        blanks = agg.get(c + "__blank") or 0
        sent = agg.get(c + "__sentinel") or 0
        missing = nulls + nans + blanks + sent
        rows.append(OrderedDict([
            ("table", tbl),
            ("partition", part_label or ""),
            ("column", c),
            ("data_type", types[c]),
            ("rows", n),
            ("nulls", nulls),
            ("nans", nans),
            ("blanks", blanks),
            ("sentinels", sent),
            ("missing_total", missing),
            ("missing_rate", round(missing / float(n), 6) if n else None),
            ("distinct_approx", agg.get(c + "__distinct")),
            ("expected_sparse", c in EXPECTED_SPARSE),
        ]))
    return rows, n


def required_column_failures(rows):
    # rows from profile_table; returns the key columns over their allowed missing rate
    out = []
    for r in rows:
        allowed = REQUIRED_COLUMNS.get(r["column"])
        if allowed is None or r["missing_rate"] is None:
            continue
        if r["missing_rate"] > allowed:
            out.append({
                "table": r["table"],
                "column": r["column"],
                "missing_rate": r["missing_rate"],
                "allowed": allowed,
                "missing_total": r["missing_total"],
            })
    return out


def classify(rate, expected_sparse):
    if rate is None:
        return "EMPTY"
    if expected_sparse:
        return "SPARSE_OK"
    if rate >= HIGH_MISSING:
        return "HIGH"
    if rate >= WARN_MISSING:
        return "WARN"
    if rate > 0:
        return "LOW"
    return "NONE"


def whitespace_check(spark, tbl, df, part_filter):
    # strings with leading/trailing spaces show up as "different" keys downstream
    out = {}
    str_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for c in str_cols[:12]:
        where = (" AND " + part_filter.replace("=", " = '") + "'") if part_filter else ""
        q = f"SELECT COUNT(*) AS n FROM {tbl} WHERE {c} IS NOT NULL AND {c} <> TRIM({c})" + where
        try:
            out[c] = spark.sql(q).first()["n"]
        except Exception as e:
            print("   whitespace check failed on", c, str(e)[:120])
    return out


def bureau_no_hit_rate(spark, period):
    # share of customers whose latest bureau pull is a no-hit
    df = spark.table(BUREAU_TABLE)
    w = df.where(F.col("load_date") <= F.lit(date_minus_days(RUN_DATE, 0)))
    latest = w.groupBy("cust_id").agg(F.max("score_dt").alias("score_dt"))
    j = w.join(latest, ["cust_id", "score_dt"], "inner")
    tot = j.count()
    no_hit = j.where(F.col("bureau_score") == BUREAU_NO_HIT).count()
    return no_hit / float(tot) if tot else None


def numeric_zero_rates(df, cols):
    # not "missing" strictly but the feature builders fill nulls with 0, so a jump in zeros
    # is usually a missing-data problem upstream
    num = [c for c in cols if c in NUMERIC_CHECK]
    if not num:
        return {}
    exprs = [F.avg(F.when(F.col(c) == 0, 1.0).otherwise(0.0)).alias(c) for c in num]
    r = df.agg(*exprs).first()
    return r.asDict() if r else {}


NUMERIC_CHECK = {
    "total_bal", "total_rev_12m", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "loan_bal", "card_bal",
    "credit_limit", "nii_3m", "fee_3m", "txn_cnt_3m", "avg_txn_amt", "login_days",
}


def summarize_table(rows):
    pdf = pd.DataFrame(rows)
    if pdf.empty:
        return pdf
    pdf["class"] = [classify(r, s) for r, s in zip(pdf["missing_rate"], pdf["expected_sparse"])]
    summ = (pdf.groupby("table")
            .agg(columns=("column", "count"),
                 rows=("rows", "max"),
                 cols_high=("class", lambda s: int((s == "HIGH").sum())),
                 cols_warn=("class", lambda s: int((s == "WARN").sum())),
                 worst_rate=("missing_rate", "max"),
                 mean_rate=("missing_rate", "mean"))
            .reset_index())
    return summ


def compare_with_previous(pdf, prev_path):
    # compares missing_rate with an earlier report csv, flags jumps > 5 points
    if not prev_path or not os.path.exists(prev_path):
        return pd.DataFrame()
    prev = pd.read_csv(prev_path)
    m = pdf.merge(prev[["table", "column", "missing_rate"]], on=["table", "column"], how="left",
                  suffixes=("", "_prev"))
    m["rate_jump"] = m["missing_rate"] - m["missing_rate_prev"]
    jumps = m[m["rate_jump"].abs() > 0.05].sort_values("rate_jump", ascending=False)
    return jumps


def write_report(rows, summ, label):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    p = os.path.join(OUTPUT_DIR, "missing_data_assessment_%s.csv" % label)
    pdf = pd.DataFrame(rows)
    if not pdf.empty:
        pdf["class"] = [classify(r, s) for r, s in zip(pdf["missing_rate"], pdf["expected_sparse"])]
    pdf.to_csv(p, index=False)
    ps = os.path.join(OUTPUT_DIR, "missing_data_summary_%s.csv" % label)
    summ.to_csv(ps, index=False)
    print("wrote", p)
    print("wrote", ps)
    return p, pdf


def print_top(pdf, n=30):
    if pdf.empty:
        return
    flagged = pdf[pdf["class"].isin(["HIGH", "WARN"])].sort_values("missing_rate", ascending=False)
    print("\nTop missing columns (excluding expected sparse):")
    print(flagged.head(n)[["table", "column", "data_type", "rows", "missing_total", "missing_rate", "class"]]
          .to_string(index=False))


def customer_dim_name():
    # look the customer dimension up in the catalog instead of hard-coding it
    for qn, row in load_catalog().items():
        if row["table_name"] == "core_customer_dim":
            return row["qualified_name"]
    return None


def orphan_keys(spark, df):
    # cust_ids not in the customer dimension count as "missing" customers
    dim = customer_dim_name()
    if dim is None:
        return None
    keys = df.select("cust_id").where(F.col("cust_id").isNotNull()).distinct()
    n = keys.join(spark.table(dim).select("cust_id"), "cust_id", "left_anti").count()
    print("   orphan cust_ids:", n)
    return n


def missing_cooccurrence(df, cols, n=20000, top=15):
    """Which columns go missing together (correlation of the null indicators on a sample).

    Args:
        df (DataFrame): partition being profiled
        cols (list): columns with at least some missing values
        n (int): rows to pull to the driver
        top (int): number of pairs to return

    Returns:
        pandas.DataFrame: col_a, col_b, corr, both_missing
    """
    cols = cols[:40]
    if len(cols) < 2:
        return pd.DataFrame()
    ind = df.select([F.col(c).isNull().cast("double").alias(c) for c in cols]).limit(n).take(n)
    mat = pd.DataFrame([r.asDict() for r in ind])
    if mat.empty:
        return pd.DataFrame()
    corr = mat.corr()
    out = []
    for i, a in enumerate(cols):
        for b in cols[i + 1:]:
            v = corr.loc[a, b]
            if pd.isna(v):
                continue
            out.append({"col_a": a, "col_b": b, "corr": round(float(v), 4),
                        "both_missing": int(((mat[a] == 1) & (mat[b] == 1)).sum())})
    res = pd.DataFrame(out)
    if res.empty:
        return res
    return res.sort_values("corr", ascending=False).head(top)


def history_trend(output_dir=OUTPUT_DIR, pattern="missing_data_assessment_"):
    # pivot of missing_rate across all reports sitting in output/
    frames = []
    for fn in sorted(os.listdir(output_dir)) if os.path.isdir(output_dir) else []:
        if not (fn.startswith(pattern) and fn.endswith(".csv")):
            continue
        try:
            f = pd.read_csv(os.path.join(output_dir, fn))
        except Exception:
            continue
        f["report"] = fn[len(pattern):-4]
        frames.append(f[["report", "table", "column", "missing_rate"]])
    if not frames:
        return pd.DataFrame()
    allf = pd.concat(frames)
    piv = allf.pivot_table(index=["table", "column"], columns="report", values="missing_rate", aggfunc="max")
    return piv


def write_html(pdf, summ, label):
    # quick html version for the data owners, no styling to speak of
    p = os.path.join(OUTPUT_DIR, "missing_data_assessment_%s.html" % label)
    with open(p, "w") as fh:
        fh.write("<html><head><meta charset='utf-8'><title>Missing data %s</title></head><body>\n" % label)
        fh.write("<h2>Summary</h2>\n")
        fh.write(summ.to_html(index=False))
        if not pdf.empty:
            fh.write("<h2>Flagged columns</h2>\n")
            fh.write(pdf[pdf["class"].isin(["HIGH", "WARN"])].to_html(index=False))
        fh.write("\n</body></html>\n")
    print("wrote", p)
    return p


def parse_args():
    ap = argparse.ArgumentParser(description="null / missing profile per table and column")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--table", default="SYNTH_FEATURES.ftr_model_input")
    g.add_argument("--layer", default=None, choices=LAYERS)
    g.add_argument("--parquet_area", default=None, help="e.g. MODEL_INPUT, C360, CREDIT")
    ap.add_argument("--run_date", default=RUN_DATE)
    ap.add_argument("--business_date", default=BUSINESS_DATE)
    ap.add_argument("--period", default=None)
    ap.add_argument("--sample_fraction", type=float, default=SAMPLE_FRACTION)
    ap.add_argument("--previous", default=None, help="previous report csv to compare against")
    ap.add_argument("--whitespace", action="store_true")
    ap.add_argument("--max_tables", type=int, default=100)
    ap.add_argument("--cooccurrence", action="store_true", help="which columns go missing together")
    ap.add_argument("--orphans", action="store_true", help="cust_ids missing from the customer dimension")
    ap.add_argument("--trend", action="store_true", help="pivot all earlier reports in output/")
    return ap.parse_args()


def main():
    args = parse_args()
    t0 = time.time()
    run_date = args.run_date
    period = args.period or period_from_date(run_date)
    business_date = args.business_date
    print("run_date", run_date, "period", period, "business_date", business_date)

    spark = generate_spark_instance(total_memory=40, total_vcpu=4, app_name="missing_data_assessment")

    all_rows = []
    extra = defaultdict(dict)

    if args.parquet_area:
        # ------------------------------------------------------------ parquet area
        path = build_parquet_path(args.parquet_area.upper(), run_date, period)
        print("reading parquet", path)
        df = spark.read.parquet(path)
        print("partitions:", df.rdd.getNumPartitions())
        df = df.cache()
        rows, n = profile_table(spark, df, "parquet:" + args.parquet_area.upper(), "run_date=" + run_date,
                                args.sample_fraction)
        print("rows", n)
        all_rows += rows
        extra["parquet:" + args.parquet_area.upper()]["zero_rates"] = numeric_zero_rates(df, df.columns)
        df.unpersist()
        label = "%s_%s" % (args.parquet_area.lower(), run_date)
    else:
        # ------------------------------------------------------------ hive tables
        if args.layer:
            tables = tables_for_layer(args.layer)[:args.max_tables]
            label = "%s_%s" % (args.layer.lower(), run_date)
        else:
            tables = [args.table]
            label = "%s_%s" % (args.table.split(".")[-1], run_date)
        print("tables:", len(tables))
        for tbl in tables:
            print("\n---", tbl)
            try:
                df, part_label = read_partition(spark, tbl, run_date, period, business_date)
            except Exception as e:
                print("   cannot read", tbl, str(e)[:200])
                continue
            # sentinel columns present on this table
            sent_cols = [c for c in SENTINELS if c in df.columns]
            if sent_cols:
                print("   sentinel columns:", sent_cols)
            print("   columns", len(df.columns))
            rows, n = profile_table(spark, df, tbl, part_label, args.sample_fraction)
            print("   rows", n, "columns", len(rows))
            if args.cooccurrence and n:
                pairs = missing_cooccurrence(df, [r["column"] for r in rows if (r["missing_rate"] or 0) > 0])
                if not pairs.empty:
                    print(pairs.head(10).to_string(index=False))
                    extra[tbl]["cooccurrence_top"] = pairs.head(10).to_dict("records")
            if args.orphans and "cust_id" in [r["column"] for r in rows] and not tbl.endswith("core_customer_dim"):
                extra[tbl]["orphan_cust_ids"] = orphan_keys(spark, df)
            if n == 0:
                print("   EMPTY PARTITION", part_label)
            all_rows += rows
            if args.whitespace:
                ws = whitespace_check(spark, tbl, df, part_label)
                extra[tbl]["whitespace"] = ws
                for c, k in ws.items():
                    if k:
                        print("   whitespace %-20s %s" % (c, k))
            zr = numeric_zero_rates(df, [r["column"] for r in rows])
            if zr:
                extra[tbl]["zero_rates"] = zr
            # print("eeeee", tbl)

        if args.layer in (None, "SYNTH_RAW") and BUREAU_TABLE in tables:
            try:
                nh = bureau_no_hit_rate(spark, period)
                print("bureau no-hit rate:", nh)
                extra[BUREAU_TABLE]["no_hit_rate"] = nh
            except Exception as e:
                print("bureau no-hit check failed", str(e)[:200])

    # ------------------------------------------------------------ report
    summ = summarize_table(all_rows)
    p, pdf = write_report(all_rows, summ, label)
    print("\nper table summary")
    print(summ.to_string(index=False))
    print_top(pdf)

    req = required_column_failures(all_rows)
    if req:
        print("\nKEY COLUMNS WITH MISSING VALUES:")
        for r in req:
            print("   %-45s %-12s rate=%.6f allowed=%s (%s rows)" % (
                r["table"], r["column"], r["missing_rate"], r["allowed"], r["missing_total"]))
        pd.DataFrame(req).to_csv(os.path.join(OUTPUT_DIR, "missing_data_key_failures_%s.csv" % label), index=False)
    else:
        print("\nkey columns ok")

    jumps = compare_with_previous(pdf, args.previous)
    if not jumps.empty:
        print("\nmissing rate jumps vs previous report:")
        print(jumps[["table", "column", "missing_rate_prev", "missing_rate", "rate_jump"]].to_string(index=False))
        jumps.to_csv(os.path.join(OUTPUT_DIR, "missing_data_jumps_%s.csv" % label), index=False)

    write_html(pdf, summ, label)
    if args.trend:
        piv = history_trend()
        if not piv.empty:
            print("\nmissing rate history (last 6 reports)")
            print(piv.iloc[:, -6:].round(4).to_string())
            piv.to_csv(os.path.join(OUTPUT_DIR, "missing_data_trend.csv"))

    with open(os.path.join(OUTPUT_DIR, "missing_data_extra_%s.json" % label), "w") as fh:
        json.dump(extra, fh, indent=2, default=str)

    # by data type, people asked whether it's mostly dates
    if not pdf.empty:
        by_type = pdf.groupby("data_type")["missing_rate"].agg(["count", "mean", "max"]).reset_index()
        print("\nby data type")
        print(by_type.to_string(index=False))

    # old layer-level rollup, nobody reads it
    # if not pdf.empty:
    #     pdf["layer"] = pdf["table"].str.split(".").str[0]
    #     print(pdf.pivot_table(index="layer", columns="class", values="column", aggfunc="count"))

    print("\ndone in %.1fs" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
