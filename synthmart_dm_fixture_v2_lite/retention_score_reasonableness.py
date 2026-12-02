"""Reasonableness check of a retention scoring run against the previous one (run by hand after the DAG).

python retention_score_reasonableness.py [business_date] [prior_business_date]

Reads only synth_mart.cust_retention_scoring and synth_mart.cust_retention_score_shap; writes a small CSV
report to output/. Checks:
    * row counts and the risk mix (High / Moderate / Low) vs the prior run
    * PSI of prob1 over 10 fixed buckets
    * mean / null rate of the 30 model inputs (drift of the inputs usually means a source table was late:
      deposit_txn or account_fact_profit not fully loaded for the last month-end)
    * every Moderate / High customer has reason codes in the shap table
"""
import os
import sys
import math
import datetime

import pyspark.sql.functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

from sparkprofile.create_spark_instance import generate_spark_instance  # noqa: E402
from synthmart.retention_model.spark_model_config import spark_model_config  # noqa: E402

OUTPUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output")
SCORE_TABLE = "synth_mart.cust_retention_scoring"
SHAP_TABLE = "synth_mart.cust_retention_score_shap"
BUCKETS = [i / 10.0 for i in range(11)]
PSI_WARN = 0.10
PSI_FAIL = 0.25


def partitions(spark, table):
    rows = spark.sql("show partitions " + table).collect()
    return sorted(r[0].split("=", 1)[1] for r in rows)


def risk_mix(spark, date):
    rows = spark.sql(f"""
        select risk_flag, count(*) as cnt
        from {SCORE_TABLE}
        where business_date = '{date}'
        group by risk_flag
    """).collect()
    return {r["risk_flag"]: r["cnt"] for r in rows}


def bucket_shares(spark, date):
    df = spark.table(SCORE_TABLE).filter(F.col("business_date") == date)
    df = df.withColumn("bucket", F.least(F.floor(F.col("prob1") * 10), F.lit(9)))
    counts = {r["bucket"]: r["count"] for r in df.groupBy("bucket").count().collect()}
    total = float(sum(counts.values())) or 1.0
    return [counts.get(b, 0) / total for b in range(10)]


def psi(expected, actual, eps=1e-6):
    value = 0.0
    for e, a in zip(expected, actual):
        e, a = max(e, eps), max(a, eps)
        value += (a - e) * math.log(a / e)
    return value


def input_profile(spark, date, cols):
    df = spark.table(SCORE_TABLE).filter(F.col("business_date") == date)
    aggs = []
    for c in cols:
        aggs.append(F.avg(F.col(c).cast("double")).alias(c + "__mean"))
        aggs.append(F.avg(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c + "__null"))
    return df.agg(*aggs).toPandas().iloc[0].to_dict()


def missing_reasons(spark, date):
    s = spark.table(SCORE_TABLE).filter((F.col("business_date") == date) & (F.col("risk_flag") != "Low"))
    r = spark.table(SHAP_TABLE).filter((F.col("business_date") == date) & F.col("reason1").isNotNull())
    return s.join(r, "cust_key", "left_anti").count()


def main(argv):
    spark = generate_spark_instance(total_memory=40, total_vcpu=4, app_name="retention-reasonableness")
    cfg = spark_model_config()

    parts = partitions(spark, SCORE_TABLE)
    current = argv[1] if len(argv) > 1 else parts[-1]
    prior = argv[2] if len(argv) > 2 else [p for p in parts if p < current][-1]
    print("current run", current, "prior run", prior)

    report = []

    mix_now, mix_before = risk_mix(spark, current), risk_mix(spark, prior)
    for k in ["High", "Moderate", "Low"]:
        a, b = mix_now.get(k, 0), mix_before.get(k, 0)
        change = (a - b) / float(b) if b else float("nan")
        report.append(("risk_mix", k, b, a, round(change, 4), "WARN" if abs(change) > 0.25 else "OK"))

    value = psi(bucket_shares(spark, prior), bucket_shares(spark, current))
    status = "FAIL" if value > PSI_FAIL else ("WARN" if value > PSI_WARN else "OK")
    report.append(("psi", "prob1", "", "", round(value, 4), status))

    cols = cfg.ncols
    before, now = input_profile(spark, prior, cols), input_profile(spark, current, cols)
    for c in cols:
        m0, m1 = before[c + "__mean"], now[c + "__mean"]
        n1 = now[c + "__null"]
        rel = abs(m1 - m0) / abs(m0) if m0 else 0.0
        flag = "WARN" if rel > 0.5 or n1 > 0.2 else "OK"
        report.append(("input_mean", c, m0, m1, round(rel, 4), flag))

    gaps = missing_reasons(spark, current)
    report.append(("shap_coverage", "moderate_high_without_reason", "", gaps, "", "FAIL" if gaps else "OK"))

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out = os.path.join(OUTPUT_DIR, "retention_reasonableness_%s.csv" % current)
    with open(out, "w") as fh:
        fh.write("check,item,prior,current,change,status\n")
        for row in report:
            fh.write(",".join(str(x) for x in row) + "\n")
    print("report written to", out)

    bad = [r for r in report if r[-1] == "FAIL"]
    for r in report:
        if r[-1] != "OK":
            print(r)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
