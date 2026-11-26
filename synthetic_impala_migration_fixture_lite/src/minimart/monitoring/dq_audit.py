"""Data-quality checks and batch control for the daily run.

Check results go to synth_audit.dq_outcome. synth_audit.batch_ctrl is a Hive ACID table that
Spark 2.4 cannot write, so batches are opened/closed with a MERGE executed through beeline.
"""

import datetime as dt
import os
import tempfile
from collections import namedtuple

from pyspark.sql import functions as F

from minimart.common import tables as tn
from minimart.common.spark_utils import get_spark
from minimart.common.sql_io import beeline_cmd, insert_overwrite, job_args, run_cmd, run_job

JOB_NAME = "dq_audit"
INPUTS = [tn.STG_TXN_EVENTS, tn.CORE_F_TXN, tn.CORE_D_CUSTOMER]
OUTPUTS = [tn.AUDIT_DQ_OUTCOME, tn.AUDIT_BATCH_CTRL]

Check = namedtuple("Check", ["check_name", "passed", "bad_rows"])
WARN_ONLY = {"f_txn_merchant_key_not_null"}


class MetricBag(object):
    """Accumulates named metrics while checks run; ``collect`` returns a plain dict."""

    def __init__(self):
        self._items = []

    def add(self, name, value):
        self._items.append((name, value))

    def collect(self):
        return dict(self._items)


def verdict(checks):
    failed = [c for c in checks if not c.passed]
    if not failed:
        return "PASS"
    return "WARN" if all(c.check_name in WARN_ONLY for c in failed) else "FAIL"


def merge_batch_sql(batch_no, feed, business_dt, state, row_cnt):
    return """MERGE INTO %(t)s AS t
USING (SELECT '%(b)s' AS batch_no, '%(f)s' AS feed, '%(d)s' AS business_dt,
              '%(s)s' AS state, %(n)d AS row_cnt) AS s
ON t.batch_no = s.batch_no
WHEN MATCHED THEN UPDATE SET state = s.state, row_cnt = s.row_cnt, closed_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT VALUES (s.batch_no, s.feed, s.business_dt, s.state, s.row_cnt,
                                     current_timestamp(), NULL);""" % dict(
        t=tn.AUDIT_BATCH_CTRL, b=batch_no, f=feed, d=business_dt, s=state, n=int(row_cnt))


def null_check(df, name, col):
    bad = df.filter(F.col(col).isNull()).count()
    return Check(name, bad == 0, bad)


def unique_check(df, name, col):
    dupes = df.groupBy(col).count().filter("count > 1").count()
    return Check(name, dupes == 0, dupes)


def run_checks(spark, run_dt, metrics):
    stg = spark.table(tn.STG_TXN_EVENTS).filter(F.col("txn_dt") == run_dt)
    fact = spark.table(tn.CORE_F_TXN).filter(F.col("txn_dt") == run_dt)
    cust = spark.table(tn.CORE_D_CUSTOMER).filter("is_current")
    stg_rows, fact_rows = stg.count(), fact.count()
    metrics.add("stg_rows", stg_rows)
    metrics.add("fact_rows", fact_rows)
    return {
        tn.CORE_F_TXN: [unique_check(fact, "f_txn_txn_ref_unique", "txn_ref"),
                        null_check(fact, "f_txn_acct_key_not_null", "acct_key"),
                        null_check(fact, "f_txn_merchant_key_not_null", "merchant_key"),
                        Check("f_txn_rowcount_matches_stage", stg_rows == fact_rows, abs(stg_rows - fact_rows))],
        tn.CORE_D_CUSTOMER: [unique_check(cust, "d_customer_one_current_row", "cust_no")],
    }


def run(spark, run_dt, dry_run=False):
    metrics = MetricBag()
    results = run_checks(spark, run_dt, metrics)
    now = dt.datetime.now()
    rows = [(table, [tuple(c) for c in checks], now, verdict(checks), run_dt) for table, checks in results.items()]
    schema = spark.table(tn.AUDIT_DQ_OUTCOME).schema
    insert_overwrite(spark, spark.createDataFrame(rows, schema), tn.AUDIT_DQ_OUTCOME, dry_run)

    batches = (spark.table(tn.STG_TXN_EVENTS).filter(F.col("txn_dt") == run_dt)
               .groupBy("batch_no").count().toLocalIterator())
    for b in batches:
        sql = merge_batch_sql(b["batch_no"], "txn_events", run_dt, "CLOSED", b["count"])
        fd, path = tempfile.mkstemp(suffix=".hql")
        with os.fdopen(fd, "w") as fh:
            fh.write(sql)
        print(run_cmd(beeline_cmd(path), dry_run=True if dry_run else os.environ.get("MINI_EXEC") != "1"))
        os.remove(path)
    print("metrics: %s" % metrics.collect())
    return len(rows)


def main(argv=None):
    args = job_args(argv, __doc__)
    run_job(get_spark(JOB_NAME), JOB_NAME, args.run_dt, run, args.dry_run)


if __name__ == "__main__":
    main()
