"""Ad-hoc query helper used by analysts from notebooks and the command line.

    spark-submit ad_hoc_queries.py --table synth_mart.customer_360 \
        --where "segment = 'MASS'" --columns customer_id,total_balance --limit 50
"""

import argparse

from synthmart.common import table_names as tn
from synthmart.common.logging_utils import get_logger
from synthmart.common.spark_session import get_spark

JOB_NAME = "ad_hoc_queries"
INPUTS = [tn.MART_CUSTOMER_360]
OUTPUTS = []

LOG = get_logger(__name__)
DEFAULT_TABLE = tn.MART_CUSTOMER_360


def build_filter(filters):
    """{'segment': 'MASS', 'region': 'NORTH'} -> "segment = 'MASS' AND region = 'NORTH'"."""
    clauses = []
    for column, value in sorted(filters.items()):
        if isinstance(value, (list, tuple)):
            clauses.append("%s IN (%s)" % (column, ", ".join("'%s'" % v for v in value)))
        elif isinstance(value, (int, float)):
            clauses.append("%s = %s" % (column, value))
        else:
            clauses.append("%s = '%s'" % (column, value))
    return " AND ".join(clauses)


def build_query(table, where=None, columns=None, limit=None, order_by=None):
    sql = "SELECT %s FROM %s" % (", ".join(columns) if columns else "*", table)
    if where:
        sql += " WHERE " + where
    if order_by:
        sql += " ORDER BY " + order_by
    if limit:
        sql += " LIMIT %d" % int(limit)
    return sql


def run_query(spark, table, where=None, columns=None, limit=100, order_by=None):
    sql = build_query(table, where, columns, limit, order_by)
    LOG.info("ad-hoc: %s", sql)
    return spark.sql(sql)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run an ad-hoc query against the marts")
    parser.add_argument("--table", default=DEFAULT_TABLE)
    parser.add_argument("--where", default=None)
    parser.add_argument("--columns", default=None)
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args(argv)
    spark = get_spark(JOB_NAME)
    columns = args.columns.split(",") if args.columns else None
    run_query(spark, args.table, args.where, columns, args.limit).show(args.limit, truncate=False)


if __name__ == "__main__":
    main()
