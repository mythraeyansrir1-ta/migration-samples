"""Month-end HTML pack: product performance, portfolio risk and application funnel."""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import month_key
from synthmart.common.job_base import run_job
from synthmart.common.paths import export_path
from synthmart.reporting import html_report

JOB_NAME = "monthly_pack"
INPUTS = [tn.MART_AGG_MONTHLY_PRODUCT_PERF, tn.MART_RISK_PORTFOLIO_SUMMARY, tn.MART_APPLICATION_FUNNEL]
OUTPUTS = ["/data/curated/exports/monthly_pack"]

SECTIONS = [
    ("Product performance", tn.MART_AGG_MONTHLY_PRODUCT_PERF, "month_key",
     ["product_name", "active_accounts", "new_accounts", "total_balance", "revenue_estimate"]),
    ("Portfolio risk", tn.MART_RISK_PORTFOLIO_SUMMARY, "snapshot_date",
     ["product_family", "score_band", "account_count", "exposure", "dpd30_plus_count"]),
    ("Application funnel", tn.MART_APPLICATION_FUNNEL, "application_month",
     ["channel", "product_family", "submitted", "approved", "declined", "approval_rate"]),
]


def partition_value(partition_col, run_date):
    return run_date if partition_col == "snapshot_date" else month_key(run_date)


def build_html(run_date, section_rows):
    """section_rows: [(title, headers, rows)]."""
    fragments = [(title, html_report.table(headers, rows)) for title, headers, rows in section_rows]
    return html_report.page("Monthly pack %s" % month_key(run_date), fragments)


def run(spark, run_date, dry_run=False):
    section_rows = []
    for title, table, part_col, cols in SECTIONS:
        rows = (spark.table(table).filter(F.col(part_col) == partition_value(part_col, run_date))
                .select(*cols).collect())
        section_rows.append((title, cols, [tuple(r) for r in rows]))
    html = build_html(run_date, section_rows)
    if not dry_run:
        spark.sparkContext.parallelize([html], 1).saveAsTextFile(export_path("monthly_pack", run_date))
    return sum(len(s[2]) for s in section_rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
