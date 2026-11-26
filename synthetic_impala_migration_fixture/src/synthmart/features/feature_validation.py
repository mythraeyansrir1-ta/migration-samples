"""Data-quality checks on the feature tables, written to synth_audit.data_quality_results."""

import datetime as dt

from pyspark.sql import functions as F

from synthmart.common import dq_checks as dq
from synthmart.common import table_names as tn
from synthmart.common.hive_utils import append_into
from synthmart.common.job_base import run_job

JOB_NAME = "feature_validation"
INPUTS = [tn.FEAT_TXN_VELOCITY, tn.FEAT_BALANCE_TREND, tn.FEAT_INTERACTION_SIGNALS,
          tn.FEAT_APPLICATION_PROFILE, tn.FEAT_CUSTOMER_RISK, tn.FEAT_STORE_WIDE]
OUTPUTS = [tn.AUDIT_DATA_QUALITY_RESULTS]

RULES = {
    tn.FEAT_TXN_VELOCITY: [dq.not_null("customer_sk"), dq.unique("customer_sk"),
                           dq.in_range("txn_count_30d", 0, 100000)],
    tn.FEAT_BALANCE_TREND: [dq.unique("customer_sk"), dq.in_range("avg_utilization_30d", 0, 5)],
    tn.FEAT_INTERACTION_SIGNALS: [dq.unique("customer_sk"), dq.in_range("avg_sentiment_30d", -1, 1)],
    tn.FEAT_APPLICATION_PROFILE: [dq.unique("customer_sk"), dq.in_range("declines_180d", 0, 1000)],
    tn.FEAT_CUSTOMER_RISK: [dq.unique("customer_sk"), dq.in_range("bureau_score", 300, 900),
                            dq.accepted_values("score_band", ["A", "B", "C", "D", "E"])],
    tn.FEAT_STORE_WIDE: [dq.not_null("customer_sk"), dq.unique("customer_sk")],
}
WARN_ONLY = ("range_avg_utilization_30d", "range_avg_sentiment_30d")


def result_row(table, results, run_date, checked_ts):
    """Tuple in table column order (Spark 2.4 sorts Row(**kwargs) fields, so avoid kwargs Rows)."""
    return (table,
            [(r.rule_name, r.passed, r.failed_rows) for r in results],
            checked_ts,
            dq.overall_status(results, warn_only=WARN_ONLY),
            run_date)


def run(spark, run_date, dry_run=False):
    checked_ts = dt.datetime.now()
    rows = []
    for table, rules in RULES.items():
        df = spark.table(table).filter(F.col("feature_date") == run_date).cache()
        rows.append(result_row(table, dq.evaluate_rules(df, rules), run_date, checked_ts))
        df.unpersist()
    schema = spark.table(tn.AUDIT_DATA_QUALITY_RESULTS).schema
    out = spark.createDataFrame(rows, schema=schema)
    append_into(spark, out, tn.AUDIT_DATA_QUALITY_RESULTS, dry_run=dry_run)
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
