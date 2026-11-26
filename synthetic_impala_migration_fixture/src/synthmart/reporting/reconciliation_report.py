"""Daily reconciliation report from synth_audit.row_count_reconciliation."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path
from synthmart.reporting.report_builder import render

JOB_NAME = "reconciliation_report"
INPUTS = [tn.AUDIT_ROW_COUNT_RECONCILIATION]
OUTPUTS = ["/data/curated/exports/reconciliation"]

HEADERS = ["source_table", "target_table", "partition_value", "source_rows", "target_rows", "diff", "status"]
TOLERANCE = 0.001


def within_tolerance(source_rows, target_rows, tolerance=TOLERANCE):
    if not source_rows:
        return target_rows in (0, None)
    return abs((target_rows or 0) - source_rows) / float(source_rows) <= tolerance


def summarize(rows):
    """rows: tuples in HEADERS order -> (ok_count, mismatch_rows)."""
    mismatches = [r for r in rows if not within_tolerance(r[3], r[4])]
    return len(rows) - len(mismatches), mismatches


def run(spark, run_date, dry_run=False):
    rows = [tuple(r) for r in spark.table(tn.AUDIT_ROW_COUNT_RECONCILIATION)
            .filter(F.col("run_date") == run_date).select(*HEADERS).collect()]
    ok, mismatches = summarize(rows)
    text = render("text", "Reconciliation %s: %d ok, %d mismatched" % (run_date, ok, len(mismatches)),
                  HEADERS, mismatches)
    if not dry_run:
        spark.sparkContext.parallelize(text.splitlines(), 1).saveAsTextFile(
            export_path("reconciliation", run_date))
    return len(mismatches)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
