#!/usr/bin/env python3
"""End-to-end comparison of the old pipeline outputs vs the re-built pipeline outputs.

The rebuilt jobs write into the mig_* databases (mig_synth_core, mig_synth_mart, ...) with the same
table names as the production SYNTH_* databases. For every table in TABLES we compare:
    - row counts for one partition
    - column list / types
    - sums of the numeric measure columns
    - a keyed full-outer diff on a sample of keys (column level mismatch counts)
and, optionally, the SQL Server IQ copy of the mart tables (row counts only).

Run it after both pipelines have finished for the same business date.
"""
import os, sys, time
import argparse
import datetime
import json
import csv

import pandas as pd
import numpy as np

from pyspark.sql import DataFrame as DF, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import NumericType, DecimalType

from sparkprofile import generate_spark_instance
from lakeio.get_config import get_config
from lakeio.vault import get_secret
from synthmart.data_engineering.utils import (
    get_sql_server_properties,
    get_most_recent_business_date,
    period_from_date,
    SQL_SERVER_DRIVER,
)

# Creating variables
BUSINESS_DATE = "2025-07-25"
RUN_DATE = "2025-07-27"
PERIOD = "202507"
# BUSINESS_DATE = "2025-06-27"
# RUN_DATE = "2025-06-29"
# PERIOD = "202506"

NEW_PREFIX = "mig_"          # mig_synth_core, mig_synth_mart ...
SAMPLE_KEYS = 50000
SUM_TOLERANCE = 0.0001       # relative
COUNT_TOLERANCE = 0
OUT_CSV = "output/e2e_migration_compare_%s.csv"
OUT_JSON = "output/e2e_migration_compare_%s.json"

# local fallback for the IQ check when the vault lookup is down (placeholder, never a real password)
IQ_FALLBACK_PASSWORD = "CHANGE_ME_NOT_A_REAL_PASSWORD"

# (layer, table, partition column, partition value kind, measure columns)
TABLES = [
    ("SYNTH_STAGE", "stg_customer", "load_date", "run", []),
    ("SYNTH_STAGE", "stg_daily_balance", "business_date", "bd", ["ledger_bal", "avail_bal"]),
    ("SYNTH_STAGE", "stg_rm_portfolio", "snapshot_month", "period", []),
    ("SYNTH_CORE", "core_customer_dim", None, None, ["age_yrs", "tenure_months"]),
    ("SYNTH_CORE", "core_daily_balances", "business_date", "bd", ["ledger_bal", "avail_bal", "avg_bal_mtd"]),
    ("SYNTH_CORE", "core_monthly_balances", "period", "period", ["avg_bal", "end_bal", "max_bal", "min_bal"]),
    ("SYNTH_CORE", "core_txn_monthly", "period", "period", ["txn_cnt", "txn_amt", "debit_cnt", "credit_cnt"]),
    ("SYNTH_CORE", "core_revenue_monthly", "period", "period", ["nii_amt", "fee_amt", "total_rev"]),
    ("SYNTH_FEATURES", "ftr_customer_360", "period", "period", ["total_bal", "total_rev_12m", "product_cnt"]),
    ("SYNTH_FEATURES", "ftr_credit_monthly", "period", "period", ["loan_bal", "card_bal", "credit_limit"]),
    ("SYNTH_FEATURES", "ftr_deposit_monthly", "period", "period", ["dda_avg_bal", "sav_avg_bal", "cd_avg_bal"]),
    ("SYNTH_FEATURES", "ftr_model_input", "period", "period", ["total_bal", "total_rev_12m"]),
    ("SYNTH_MART", "mart_customer_summary", "business_date", "bd", ["total_bal", "total_rev_12m", "attrition_score"]),
    ("SYNTH_MART", "mart_rm_book", "business_date", "bd", ["book_bal", "book_rev"]),
    ("SYNTH_MART", "mart_attrition_scores", "run_date", "run", ["score"]),
    ("SYNTH_MART", "mart_portfolio_snapshot", "business_date", "bd", ["cust_cnt", "total_bal", "total_rev"]),
    ("SYNTH_MART", "mart_nbs_recommendations", "run_date", "run", ["propensity"]),
    # ("SYNTH_MART", "mart_shap_explanations", "run_date", "run", ["shap_value"]),   # 400M rows, run separately
    # ("SYNTH_AUDIT", "aud_row_counts", None, None, ["row_cnt"]),
]

# key columns, cust_id unless overridden here
KEY_COLS = {
    "SYNTH_MART.mart_rm_book": ["a_user_id", "cust_id", "rm_role_cd"],
    "SYNTH_MART.mart_portfolio_snapshot": ["a_user_id", "region_cd"],
    "SYNTH_CORE.core_monthly_balances": ["cust_id", "product_family"],
    "SYNTH_STAGE.stg_daily_balance": ["acct_id"],
}
DEFAULT_KEY = ["cust_id"]

# IQ tables that should match the mart partition row-for-row
IQ_COPIES = {
    "mart_rm_book": "IQ_RMBook",
    "mart_customer_summary": "IQ_CustomerSummary",
    "mart_portfolio_snapshot": "IQ_PortfolioSnapshot",
    "mart_attrition_scores": "IQ_AttritionScores",
}

SKIP_COLS = {"load_ts", "etl_batch_id"}
QUANTILES = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]

# tables where the new pipeline is allowed to have more partitions (backfilled further back)
BACKFILLED = {"core_monthly_balances", "core_txn_monthly", "ftr_customer_360"}

# known differences signed off by the data owners, reported but not failed
KNOWN_DIFFS = {
    # table: {column: reason}
    "core_customer_dim": {"region_cd": "branch re-map 2025-05, new pipeline uses the current map"},
    "mart_customer_summary": {"attrition_score": "scores rounded to 6dp in the new job"},
    "ftr_model_input": {"utilization_pct": "float vs double, see releasenotes 3.12.0"},
}


def part_value(kind, business_date, run_date, period):
    if kind == "bd":
        return business_date
    if kind == "run":
        return run_date
    if kind == "period":
        return period
    return None


def old_name(layer, table):
    return layer + "." + table


def new_name(layer, table):
    return NEW_PREFIX + layer.lower() + "." + table


def keys_for(layer, table):
    return KEY_COLS.get(old_name(layer, table), DEFAULT_KEY)


def row_count(spark, tbl, part_col, part_val):
    if part_col is None:
        return spark.sql(f"SELECT COUNT(*) AS n FROM {tbl}").first()["n"]
    return spark.sql(f"SELECT COUNT(*) AS n FROM {tbl} WHERE {part_col} = '{part_val}'").first()["n"]


def latest_partition(spark, tbl):
    # SHOW PARTITIONS returns 'business_date=2025-07-25' style strings
    vals = list_partitions(spark, tbl)
    return vals[-1] if vals else None


def measure_sums(spark, tbl, measures, part_col, part_val):
    if not measures:
        return {}
    sel = ", ".join("SUM(CAST(%s AS DOUBLE)) AS %s" % (m, m) for m in measures)
    where = "" if part_col is None else " WHERE " + part_col + " = '" + str(part_val) + "'"
    row = spark.sql("SELECT " + sel + " FROM " + tbl + where).first()
    return row.asDict() if row else {}


def load_side(spark, tbl, part_col, part_val):
    df = spark.table(tbl)
    if part_col is not None:
        df = df.where(F.col(part_col) == part_val)
    return df


def compare_schema(old_df, new_df):
    issues = []
    old_t = dict(old_df.dtypes)
    new_t = dict(new_df.dtypes)
    for c in old_t:
        if c in SKIP_COLS:
            continue
        if c not in new_t:
            issues.append(("missing_in_new", c, old_t[c], None))
        elif old_t[c] != new_t[c]:
            # decimal(18,2) vs decimal(38,10) is allowed for now
            if old_t[c].startswith("decimal") and new_t[c].startswith("decimal"):
                print("   decimal precision differs", c, old_t[c], new_t[c])
                continue
            issues.append(("type_mismatch", c, old_t[c], new_t[c]))
    for c in new_t:
        if c not in old_t and c not in SKIP_COLS:
            issues.append(("extra_in_new", c, None, new_t[c]))
    return issues


def numeric_cols(df):
    out = []
    for f in df.schema.fields:
        if isinstance(f.dataType, NumericType):
            out.append(f.name)
    return out


def keyed_diff(spark, old_df, new_df, keys, sample_keys=SAMPLE_KEYS):
    # diff a sample of keys column by column; register the new side as a view so the
    # mismatch query can be eyeballed / re-run in the notebook
    common = [c for c in old_df.columns if c in new_df.columns and c not in keys and c not in SKIP_COLS]
    key_sample = old_df.select(*keys).distinct().limit(sample_keys)
    o = old_df.join(key_sample, keys, "inner")
    n = new_df.join(key_sample, keys, "inner")
    o = o.select(*keys, *[F.col(c).alias("o__" + c) for c in common])
    n = n.select(*keys, *[F.col(c).alias("n__" + c) for c in common])
    j = o.join(n, keys, "full_outer")
    exprs = [F.sum(F.when(F.col("o__" + common[0]).isNull() & F.col("n__" + common[0]).isNotNull(), 1)
                   .otherwise(0)).alias("__only_new")] if common else []
    for c in common:
        mism = ~F.col("o__" + c).eqNullSafe(F.col("n__" + c))
        exprs.append(F.sum(F.when(mism, 1).otherwise(0)).alias(c))
    exprs.append(F.count(F.lit(1)).alias("__rows"))
    res = j.agg(*exprs).first().asDict()
    return res, j, common


def mismatch_examples(spark, j, keys, col, n=10):
    j.createOrReplaceTempView("e2e_diff_rows")
    key_list = ", ".join(keys)
    q = f"""
        SELECT {key_list}, o__{col} AS old_val, n__{col} AS new_val
        FROM e2e_diff_rows
        WHERE NOT (o__{col} <=> n__{col})
        LIMIT {n}
    """
    return spark.sql(q)


def iq_count(spark, iq_table, business_date, environment, home_path="/home/workbench"):
    # row count on the SQL Server copy; only runs with DRY_RUN=0
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: would count dbo.%s for %s" % (iq_table, business_date))
        return None
    url, props = get_sql_server_properties(environment, home_path)
    pwd = props.get("password") or IQ_FALLBACK_PASSWORD
    q = "(SELECT COUNT(*) AS n FROM dbo." + iq_table + " WHERE business_date = '" + business_date + "') q"
    df = (spark.read.format("jdbc")
          .option("url", url)
          .option("driver", SQL_SERVER_DRIVER)
          .option("dbtable", q)
          .option("user", props["user"])
          .option("password", pwd)
          .load())
    return df.first()["n"]


def null_counts(df, cols):
    if not cols:
        return {}
    exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]
    row = df.agg(*exprs).first()
    return row.asDict() if row else {}


def list_partitions(spark, tbl):
    parts = spark.sql(f"SHOW PARTITIONS {tbl}").take(5000)
    return sorted(r[0].split("=", 1)[1] for r in parts)


def partition_coverage(spark, layer, table, part_col, last_n=6):
    """Compares the last N partitions present on both sides.

    Args:
        spark (SparkSession): session
        layer (str): SYNTH_* database
        table (str): table name
        part_col (str): partition column or None
        last_n (int): how many of the most recent old partitions to check

    Returns:
        dict: missing_in_new / extra_in_new lists
    """
    if part_col is None:
        return {}
    try:
        p_old = list_partitions(spark, old_name(layer, table))[-last_n:]
        p_new = set(list_partitions(spark, new_name(layer, table)))
    except Exception as e:
        print("   partition listing failed", str(e)[:200])
        return {"error": str(e)[:200]}
    missing = [p for p in p_old if p not in p_new]
    extra = sorted(p for p in p_new if p > (p_old[-1] if p_old else ""))
    if table in BACKFILLED:
        extra = []
    return {"missing_in_new": missing, "extra_in_new": extra}


def apply_known_diffs(table, rec):
    known = KNOWN_DIFFS.get(table, {})
    if not known or not rec.get("diff_cols"):
        return rec
    left = []
    for item in rec["diff_cols"].split(";"):
        col = item.split(":")[0]
        if col in known:
            print("   known difference on %s: %s" % (col, known[col]))
        else:
            left.append(item)
    rec["diff_cols_unexplained"] = ";".join(left)
    if not left and rec.get("status") == "DIFF" and rec.get("rows_diff") == 0:
        rec["status"] = "MATCH_KNOWN"
    return rec


def write_markdown(rows, run_date, business_date):
    p = "output/e2e_migration_compare_%s.md" % run_date
    with open(p, "w") as fh:
        fh.write("# e2e migration compare %s (business_date %s)\n\n" % (run_date, business_date))
        fh.write("| table | status | rows old | rows new | worst sum diff | cells | columns |\n")
        fh.write("|---|---|---|---|---|---|---|\n")
        for r in rows:
            fh.write("| %s | %s | %s | %s | %s | %s | %s |\n" % (
                r["table"], r.get("status"), r.get("rows_old"), r.get("rows_new"),
                r.get("worst_sum_rel_diff"), r.get("diff_cells", ""), r.get("diff_cols", "")))
    print("wrote", p)
    return p


# def compare_with_pandas(spark, old_tbl, new_tbl, keys):
#     # first version, ran out of driver memory on core_daily_balances
#     a = spark.table(old_tbl).toPandas()
#     b = spark.table(new_tbl).toPandas()
#     m = a.merge(b, on=keys, how="outer", suffixes=("_old", "_new"), indicator=True)
#     print(m["_merge"].value_counts())
#     for c in a.columns:
#         if c in keys:
#             continue
#         print(c, (m[c + "_old"] != m[c + "_new"]).sum())


def rel_diff(a, b):
    if a is None and b is None:
        return 0.0
    if a is None or b is None:
        return float("inf")
    a, b = float(a), float(b)
    if a == 0 and b == 0:
        return 0.0
    return abs(a - b) / max(abs(a), abs(b))


def failed_from_previous(path):
    # re-run only what failed last time: reads a previous output csv
    if not path or not os.path.exists(path):
        print("no previous result file", path)
        return []
    out = []
    with open(path) as fh:
        for r in csv.DictReader(fh):
            if r.get("status") not in ("MATCH", "MATCH_KNOWN"):
                out.append(r["table"].split(".", 1)[1])
    print("previously failed:", out)
    return out


def write_outputs(rows, run_date):
    os.makedirs("output", exist_ok=True)
    p = OUT_CSV % run_date
    pd.DataFrame(rows).to_csv(p, index=False)
    with open(OUT_JSON % run_date, "w") as fh:
        json.dump(rows, fh, indent=1, default=str)
    print("wrote", p)
    return p


def compare_table(spark, args, layer, table, part_col, kind, measures, business_date, run_date, period):
    """Compares one table old vs new. Returns (record, ok)."""
    t_start = time.time()
    old_tbl = old_name(layer, table)
    new_tbl = new_name(layer, table)
    part_val = part_value(kind, business_date, run_date, period)
    if args.latest and part_col is not None:
        part_val = latest_partition(spark, old_tbl)
    print("\n" + "=" * 90)
    print(old_tbl, "<->", new_tbl, part_col, part_val)

    rec = {"table": old_tbl, "new_table": new_tbl, "partition": "%s=%s" % (part_col, part_val)}
    try:
        n_old = row_count(spark, old_tbl, part_col, part_val)
        n_new = row_count(spark, new_tbl, part_col, part_val)
    except Exception as e:
        print("   could not count:", str(e)[:300])
        rec["status"] = "ERROR"
        rec["error"] = str(e)[:300]
        return rec, False
    rec["rows_old"] = n_old
    rec["rows_new"] = n_new
    rec["rows_diff"] = n_new - n_old
    print("   rows old=%s new=%s diff=%s" % (n_old, n_new, n_new - n_old))

    old_df = load_side(spark, old_tbl, part_col, part_val)
    new_df = load_side(spark, new_tbl, part_col, part_val)

    # schema
    issues = compare_schema(old_df, new_df)
    rec["schema_issues"] = len(issues)
    for kind_, col, t_old, t_new in issues:
        print("   schema:", kind_, col, t_old, t_new)
    # type check per measure column - old jobs wrote some of these as int
    o_types = dict(old_df.dtypes)
    n_types = dict(new_df.dtypes)
    for m in measures:
        if m in o_types and m in n_types and o_types[m] != n_types[m]:
            print("   measure type differs", m, o_types[m], n_types[m])

    # null counts on the measure columns, the old jobs coalesced to 0 in places
    nulls_old = null_counts(old_df, measures)
    nulls_new = null_counts(new_df, measures)
    for m in measures:
        if nulls_old.get(m) != nulls_new.get(m):
            print("   null count differs %-18s old=%s new=%s" % (m, nulls_old.get(m), nulls_new.get(m)))
    rec["null_diffs"] = sum(1 for m in measures if nulls_old.get(m) != nulls_new.get(m))

    # rough distribution check, approxQuantile is cheap enough on one partition
    if args.quantiles and measures:
        q_old = old_df.approxQuantile(measures, QUANTILES, 0.01)
        q_new = new_df.approxQuantile(measures, QUANTILES, 0.01)
        for m, qo, qn in zip(measures, q_old, q_new):
            gaps = [rel_diff(a, b) for a, b in zip(qo, qn)]
            if max(gaps or [0]) > 0.001:
                print("   quantiles differ", m, ["%.2f" % g for g in gaps])

    # sums
    s_old = measure_sums(spark, old_tbl, measures, part_col, part_val)
    s_new = measure_sums(spark, new_tbl, measures, part_col, part_val)
    worst = 0.0
    for m in measures:
        d = rel_diff(s_old.get(m), s_new.get(m))
        worst = max(worst, d)
        flag = "" if d <= SUM_TOLERANCE else "   <-- MISMATCH"
        print("   sum %-20s old=%-20s new=%-20s rel=%.6f%s" % (m, s_old.get(m), s_new.get(m), d, flag))
    rec["worst_sum_rel_diff"] = worst

    # keyed diff
    if not args.no_diff:
        keys = keys_for(layer, table)
        missing_keys = [k for k in keys if k not in new_df.columns]
        if missing_keys:
            print("   key columns missing on new side:", missing_keys)
            rec["diff"] = "skipped"
        else:
            old_df = old_df.cache()
            new_df = new_df.cache()
            res, j, common = keyed_diff(spark, old_df, new_df, keys)
            total_mism = 0
            bad_cols = []
            for c in common:
                if res.get(c):
                    total_mism += res[c]
                    bad_cols.append((c, res[c]))
            rec["diff_rows"] = res.get("__rows")
            rec["diff_cells"] = total_mism
            rec["diff_cols"] = ";".join("%s:%s" % bc for bc in sorted(bad_cols, key=lambda x: -x[1])[:10])
            print("   keyed diff rows=%s mismatched cells=%s" % (res.get("__rows"), total_mism))
            if bad_cols:
                worst_col = sorted(bad_cols, key=lambda x: -x[1])[0][0]
                ex = mismatch_examples(spark, j, keys, worst_col)
                ex_pdf = ex.toPandas()
                print(ex_pdf.to_string(index=False))
            old_df.unpersist()
            new_df.unpersist()

    # IQ copy
    if args.check_iq and table in IQ_COPIES:
        n_iq = iq_count(spark, IQ_COPIES[table], business_date, args.env)
        rec["rows_iq"] = n_iq
        if n_iq is not None and n_iq != n_new:
            print("   IQ count differs: iq=%s new=%s" % (n_iq, n_new))

    ok = abs(rec["rows_diff"]) <= COUNT_TOLERANCE and worst <= SUM_TOLERANCE and rec.get("diff_cells", 0) == 0 \
        and rec["schema_issues"] == 0
    rec["status"] = "MATCH" if ok else "DIFF"
    rec["seconds"] = round(time.time() - t_start, 1)
    if args.coverage:
        cov = partition_coverage(spark, layer, table, part_col)
        rec["partitions_missing_in_new"] = ";".join(cov.get("missing_in_new", []))
        rec["partitions_extra_in_new"] = ";".join(cov.get("extra_in_new", []))
        if cov.get("missing_in_new"):
            print("   partitions missing in new:", cov["missing_in_new"])
            ok = False
            rec["status"] = "DIFF"
    rec = apply_known_diffs(table, rec)
    if rec["status"] == "MATCH_KNOWN":
        ok = True
    print("   ->", rec["status"], "(%.1fs)" % rec["seconds"])
    return rec, ok


def parse_args():
    ap = argparse.ArgumentParser(description="old vs new pipeline output comparison")
    ap.add_argument("--business_date", default=None)
    ap.add_argument("--run_date", default=RUN_DATE)
    ap.add_argument("--layer", default=None, help="only compare one layer, e.g. SYNTH_MART")
    ap.add_argument("--table", action="append", default=[], help="only these tables (repeatable)")
    ap.add_argument("--no_diff", action="store_true", help="counts + sums only")
    ap.add_argument("--check_iq", action="store_true", help="also count the SQL Server IQ copies")
    ap.add_argument("--latest", action="store_true", help="use each table's latest partition instead")
    ap.add_argument("--env", default=os.getenv("SQL_ENVIRONMENT", "dev"))
    ap.add_argument("--rerun_failed", default=None, help="previous output csv; only re-run tables that failed")
    ap.add_argument("--quantiles", action="store_true", help="approxQuantile compare of the measures")
    ap.add_argument("--coverage", action="store_true", help="compare the last 6 partitions present on each side")
    return ap.parse_args()


def main():
    args = parse_args()
    t0 = time.time()
    spark = generate_spark_instance(total_memory=80, total_vcpu=8, app_name="e2e_test_migration")
    spark.conf.set("spark.sql.caseSensitive", "false")

    business_date = args.business_date or get_most_recent_business_date(spark, args.run_date)
    run_date = args.run_date
    period = period_from_date(run_date)
    cfg = get_config(args.env)
    print("business_date", business_date, "run_date", run_date, "period", period, "env", cfg["environment"])

    tables = TABLES
    if args.layer:
        tables = [t for t in tables if t[0] == args.layer.upper()]
    if args.table:
        tables = [t for t in tables if t[1] in args.table]
    if args.rerun_failed:
        prev = failed_from_previous(args.rerun_failed)
        tables = [t for t in tables if t[1] in prev]
    # tables = [t for t in tables if t[0] != "SYNTH_STAGE"]   # stage was signed off 2025-06
    print("tables to compare:", len(tables))

    rows = []
    failures = []
    for layer, table, part_col, kind, measures in tables:
        rec, ok = compare_table(spark, args, layer, table, part_col, kind, measures, business_date, run_date, period)
        rows.append(rec)
        if not ok:
            failures.append(rec["table"])
        # if rec.get("status") == "ERROR":
        #     break

    # ------------------------------------------------------------------ extra checks
    # the integer rounding check on the RM book: old job cast book_bal to int before summing
    # for the portfolio snapshot, the new one keeps decimals. Count customers where it matters.
    bd = business_date
    rb_new = new_name("SYNTH_MART", "mart_rm_book")
    try:
        rounding = spark.sql(f"""
            SELECT COUNT(*) AS n
            FROM {rb_new}
            WHERE business_date = '{bd}'
              AND CAST(book_bal AS INT) != ROUND(book_bal, 0)
        """).first()["n"]
        print("rm_book rows affected by int rounding:", rounding)
    except Exception as e:
        print("rounding check failed", str(e)[:200])

    # ------------------------------------------------------------------ summary
    print("\n" + "#" * 90)
    for r in rows:
        print("%-45s %-6s rows %s -> %s  sums %.6f  cells %s" % (
            r["table"], r.get("status"), r.get("rows_old"), r.get("rows_new"),
            r.get("worst_sum_rel_diff", 0.0) or 0.0, r.get("diff_cells", "-")))
    print("#" * 90)
    print("tables with differences:", len(failures))
    for f_ in failures:
        print("   ", f_)
    write_outputs(rows, run_date)
    write_markdown(rows, run_date, business_date)
    print("total %.1fs" % (time.time() - t0))

    # old version wrote the result into a hive audit table, dropped because only
    # data_engineering.reconciliation should write SYNTH_AUDIT
    # res_df = spark.createDataFrame(pd.DataFrame(rows))
    # res_df.write.mode("append").saveAsTable("synth_sandbox.e2e_results")

    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
