"""Shared ``main`` wiring for spark-submit entry points.

Job modules define JOB_NAME, INPUTS, OUTPUTS and ``run(spark, run_date, dry_run)``
and end with::

    if __name__ == "__main__":
        run_job(JOB_NAME, run, __doc__)
"""

from synthmart.common.audit import JobAudit
from synthmart.common.cli import build_parser
from synthmart.common.logging_utils import quiet_py4j
from synthmart.common.spark_session import get_spark, stop_quietly


def run_job(job_name, run_fn, description=None, argv=None, spark_conf=None):
    args = build_parser(description).parse_args(argv)
    spark = get_spark(job_name, conf=spark_conf)
    quiet_py4j(spark)
    try:
        with JobAudit(spark, job_name, args.run_date, enabled=not args.dry_run) as audit:
            result = run_fn(spark, args.run_date, dry_run=args.dry_run)
            if isinstance(result, int):
                audit.rows_written = result
        return 0
    finally:
        stop_quietly(spark)
