"""Monthly application funnel.

synth_mart.application_funnel is produced by the HiveQL in
sql/marts/mart_application_funnel.hql (dynamic-partition INSERT OVERWRITE with
percentile_approx). This job renders that file for the run month, executes it
through spark.sql and checks the funnel arithmetic of the result.
"""

from pyspark.sql import functions as F

from synthmart.common import table_names as tn
from synthmart.common.date_utils import first_day_of_month, last_day_of_month, month_key
from synthmart.common.job_base import run_job
from synthmart.common.sql_templates import run_sql_file
from synthmart.analytics.kpi_math import approval_rate

JOB_NAME = "application_funnel"
SQL_FILE = "sql/marts/mart_application_funnel.hql"
INPUTS = [tn.MART_APPLICATION_FUNNEL]
OUTPUTS = []


def sql_variables(run_date):
    return {
        "run_date": run_date,
        "start_date": first_day_of_month(run_date),
        "application_month": month_key(run_date),
        "month_key": month_key(run_date),
        "month_start": first_day_of_month(run_date),
        "month_end": last_day_of_month(run_date),
    }


def funnel_is_consistent(submitted, approved, declined, rate, tolerance=1e-6):
    if submitted is None or approved is None or declined is None:
        return False
    if approved + declined > submitted:
        return False
    return abs((rate or 0.0) - approval_rate(approved, submitted)) <= tolerance


def check_partition(df):
    rows = df.select("channel", "product_family", "submitted", "approved", "declined", "approval_rate").collect()
    return [(r.channel, r.product_family) for r in rows
            if not funnel_is_consistent(r.submitted, r.approved, r.declined, r.approval_rate)]


def run(spark, run_date, dry_run=False):
    statements = run_sql_file(spark, SQL_FILE[len("sql/"):], sql_variables(run_date), dry_run=dry_run)
    if dry_run:
        return None
    partition = spark.table(tn.MART_APPLICATION_FUNNEL).filter(F.col("application_month") == month_key(run_date))
    bad = check_partition(partition)
    if bad:
        raise ValueError("inconsistent funnel rows: %s" % bad[:5])
    return len(statements)


if __name__ == "__main__":
    run_job(JOB_NAME, run, __doc__)
