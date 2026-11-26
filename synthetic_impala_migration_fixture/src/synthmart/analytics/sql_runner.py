"""Execute a file from sql/ with the right engine.

Files ending in ``_impala.sql`` go to impala-shell; ``.hql`` files are rendered
and executed statement by statement through spark.sql (Hive support enabled).

    spark-submit sql_runner.py --sql-file marts/mart_application_funnel.hql --run-date 2024-03-31
"""

import os

from synthmart.common.cli import build_parser
from synthmart.common.date_utils import first_day_of_month, last_day_of_month, lookback, month_key
from synthmart.common.impala_utils import impala_shell_cmd, run_impala
from synthmart.common.logging_utils import get_logger
from synthmart.common.spark_session import get_spark, stop_quietly
from synthmart.common.sql_templates import SQL_ROOT, run_sql_file

LOG = get_logger(__name__)


def engine_for(path):
    if path.endswith("_impala.sql"):
        return "impala"
    if path.endswith((".hql", ".sql")):
        return "hive"
    raise ValueError("not a SQL file: %s" % path)


def default_variables(run_date, retention_days=400):
    return {
        "run_date": run_date,
        "month_key": month_key(run_date),
        "application_month": month_key(run_date),
        "month_start": first_day_of_month(run_date),
        "month_end": last_day_of_month(run_date),
        "retention_cutoff": lookback(run_date, retention_days),
    }


def execute(relative_path, run_date, spark=None, dry_run=False):
    variables = default_variables(run_date)
    if engine_for(relative_path) == "impala":
        cmd = impala_shell_cmd(query_file=os.path.join(SQL_ROOT, relative_path), variables=variables)
        return run_impala(cmd, dry_run=dry_run)
    return run_sql_file(spark, relative_path, variables, dry_run=dry_run)


def main(argv=None):
    parser = build_parser(__doc__)
    parser.add_argument("--sql-file", required=True, help="path relative to sql/")
    args = parser.parse_args(argv)
    spark = None if engine_for(args.sql_file) == "impala" else get_spark("sql_runner")
    try:
        LOG.info("running %s for %s", args.sql_file, args.run_date)
        execute(args.sql_file, args.run_date, spark, dry_run=args.dry_run)
    finally:
        if spark is not None:
            stop_quietly(spark)


if __name__ == "__main__":
    main()
