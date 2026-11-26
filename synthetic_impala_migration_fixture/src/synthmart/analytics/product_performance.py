"""Monthly product performance mart.

synth_mart.agg_monthly_product_perf is built in Impala by
sql/marts/mart_agg_monthly_product_perf_impala.sql (INSERT OVERWRITE ... PARTITION).
This job runs that file through impala-shell for the month of the run date and
then validates the resulting partition from Spark.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import first_day_of_month, last_day_of_month, month_key
from synthmart.common.impala_utils import impala_shell_cmd, refresh_statement, run_impala
from synthmart.common.job_base import run_job
from synthmart.common.logging_utils import get_logger

JOB_NAME = "product_performance"
SQL_FILE = "sql/marts/mart_agg_monthly_product_perf_impala.sql"
INPUTS = [tn.MART_AGG_MONTHLY_PRODUCT_PERF]
OUTPUTS = []

LOG = get_logger(__name__)


def sql_variables(run_date):
    return {
        "run_date": run_date,
        "month_key": month_key(run_date),
        "month_start": first_day_of_month(run_date),
        "month_end": last_day_of_month(run_date),
    }


def build_command(run_date, sql_root="."):
    return impala_shell_cmd(query_file="%s/%s" % (sql_root.rstrip("/"), SQL_FILE),
                            variables=sql_variables(run_date))


def validation_failures(rows):
    """rows: dicts with product_sk / active_accounts / total_balance / revenue_estimate."""
    problems = []
    for row in rows:
        if row["active_accounts"] is not None and row["active_accounts"] < 0:
            problems.append("negative active_accounts for product_sk=%s" % row["product_sk"])
        if row["revenue_estimate"] is not None and row["revenue_estimate"] < 0:
            problems.append("negative revenue for product_sk=%s" % row["product_sk"])
    return problems


def run(spark, run_date, dry_run=False):
    run_impala(build_command(run_date), dry_run=dry_run)
    run_impala(impala_shell_cmd(query=refresh_statement(tn.MART_AGG_MONTHLY_PRODUCT_PERF)), dry_run=dry_run)
    if dry_run:
        return None
    partition = spark.table(tn.MART_AGG_MONTHLY_PRODUCT_PERF).filter(F.col("month_key") == month_key(run_date))
    rows = [r.asDict() for r in partition.select("product_sk", "active_accounts", "total_balance",
                                                  "revenue_estimate").collect()]
    problems = validation_failures(rows)
    if problems:
        raise ValueError("; ".join(problems[:10]))
    LOG.info("validated %d product rows for %s", len(rows), month_key(run_date))
    return len(rows)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
