"""Executive KPI extract: last 30 days from the Impala KPI view with day-over-day deltas."""

from pyspark.sql import functions as F

from synthmart.analytics.kpi_math import growth_rate
from synthmart.common import table_names as tn
from synthmart.common.date_utils import lookback
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path
from synthmart.reporting.report_builder import render

JOB_NAME = "executive_kpis"
INPUTS = [tn.MART_VW_EXECUTIVE_KPIS]
OUTPUTS = ["/data/curated/exports/executive_kpis"]

HEADERS = ["txn_date", "txn_count", "amount_base_sum", "amount_dod", "exposure", "dpd30_plus_count"]


def with_deltas(rows):
    """rows sorted by date: (txn_date, txn_count, amount, exposure, dpd30) -> rows with amount growth."""
    out, previous = [], None
    for txn_date, count, amount, exposure, dpd in rows:
        out.append((txn_date, count, amount, growth_rate(amount, previous), exposure, dpd))
        previous = amount
    return out


def fetch(spark, run_date, days=30):
    rows = (spark.table(tn.MART_VW_EXECUTIVE_KPIS)
            .filter(F.col("txn_date").between(lookback(run_date, days - 1), run_date))
            .orderBy("txn_date")
            .collect())
    return [(r.txn_date, r.txn_count, r.amount_base_sum, r.exposure, r.dpd30_plus_count) for r in rows]


def run(spark, run_date, dry_run=False):
    rows = with_deltas(fetch(spark, run_date))
    html = render("html", "Executive KPIs to %s" % run_date, HEADERS, rows)
    if not dry_run:
        spark.sparkContext.parallelize([html], 1).saveAsTextFile(export_path("executive_kpis", run_date))
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
