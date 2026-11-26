"""Evaluate data-quality rules on key tables and record the outcome."""

import datetime as dt

from pyspark.sql import functions as F
from pyspark.sql.types import (ArrayType, BooleanType, LongType, StringType, StructField, StructType,
                               TimestampType)

from synthmart.common import dq_checks as dq
from synthmart.common import table_names as tn
from synthmart.common.constants import ACCOUNT_STATUSES, CHANNELS
from synthmart.common.hive_utils import append_into
from synthmart.common.job_base import run_job

JOB_NAME = "dq_runner"
INPUTS = [tn.STG_TRANSACTIONS, tn.CORE_DIM_CUSTOMER, tn.CORE_DIM_ACCOUNT, tn.CORE_FACT_TRANSACTION,
          tn.MART_CUSTOMER_360]
OUTPUTS = [tn.AUDIT_DATA_QUALITY_RESULTS]

# table -> (partition column or None, rules, rules that only warn)
RULES = {
    tn.STG_TRANSACTIONS: ("txn_date", [dq.not_null("txn_id"), dq.unique("txn_id"),
                                       dq.accepted_values("channel", CHANNELS)], ()),
    tn.CORE_DIM_CUSTOMER: (None, [dq.not_null("customer_sk"), dq.in_range("birth_year", 1900, 2010)],
                           ("range_birth_year",)),
    tn.CORE_DIM_ACCOUNT: (None, [dq.not_null("account_sk"), dq.accepted_values("status", ACCOUNT_STATUSES)], ()),
    tn.CORE_FACT_TRANSACTION: ("txn_date", [dq.not_null("account_sk"), dq.not_null("amount_base")], ()),
    tn.MART_CUSTOMER_360: (None, [dq.unique("customer_sk"), dq.in_range("latest_risk_score", 0.0, 1.0)], ()),
}

RESULT_SCHEMA = StructType([
    StructField("table_name", StringType()),
    StructField("rule_results", ArrayType(StructType([
        StructField("rule_name", StringType()),
        StructField("passed", BooleanType()),
        StructField("failed_rows", LongType())]))),
    StructField("checked_ts", TimestampType()),
    StructField("overall_status", StringType()),
    StructField("run_date", StringType()),
])


def result_row(table, results, run_date, warn_only=(), checked_ts=None):
    return (table, [(r.rule_name, r.passed, r.failed_rows) for r in results],
            checked_ts or dt.datetime.now(), dq.overall_status(results, warn_only), run_date)


def check_table(spark, table, run_date):
    partition_col, rules, warn_only = RULES[table]
    df = spark.table(table)
    if partition_col:
        df = df.filter(F.col(partition_col) == run_date)
    return result_row(table, dq.evaluate_rules(df, rules), run_date, warn_only)


def run(spark, run_date, dry_run=False):
    rows = [check_table(spark, table, run_date) for table in RULES]
    results = spark.createDataFrame(rows, RESULT_SCHEMA)
    append_into(spark, results, tn.AUDIT_DATA_QUALITY_RESULTS, dry_run=dry_run)
    failed = [r[0] for r in rows if r[3] == "FAIL"]
    if failed:
        raise RuntimeError("data quality failures in: %s" % ", ".join(failed))
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
