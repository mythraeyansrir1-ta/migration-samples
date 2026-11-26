"""Hive write and metadata helpers.

Writes go through ``insertInto`` so the Hive table definition (column order,
partitioning, storage format) stays the source of truth.
"""

from synthmart.common.catalog_columns import PARTITION_COLUMNS, column_names
from synthmart.common.logging_utils import get_logger

LOG = get_logger(__name__)


def enable_dynamic_partitions(spark):
    spark.sql("SET hive.exec.dynamic.partition=true")
    spark.sql("SET hive.exec.dynamic.partition.mode=nonstrict")


def partition_spec_sql(spec):
    """{'load_date': '2024-01-31'} -> "load_date='2024-01-31'"."""
    return ", ".join("%s='%s'" % (k, v) for k, v in spec.items())


def insert_overwrite(spark, df, table, dry_run=False):
    """INSERT OVERWRITE a table, dynamic on its partition columns.

    The DataFrame is reordered to the catalog column order (partition columns last)
    because insertInto is positional.
    """
    ordered = df.select(*column_names(table))
    if dry_run:
        LOG.info("dry-run: would overwrite %s with columns %s", table, ordered.columns)
        return ordered
    enable_dynamic_partitions(spark)
    ordered.write.mode("overwrite").insertInto(table, overwrite=True)
    return ordered


def append_into(spark, df, table, dry_run=False):
    ordered = df.select(*column_names(table))
    if not dry_run:
        ordered.write.mode("append").insertInto(table)
    return ordered


def add_partition_sql(table, spec, location=None):
    sql = "ALTER TABLE %s ADD IF NOT EXISTS PARTITION (%s)" % (table, partition_spec_sql(spec))
    if location:
        sql += " LOCATION '%s'" % location
    return sql


def drop_partition_sql(table, spec):
    return "ALTER TABLE %s DROP IF EXISTS PARTITION (%s) PURGE" % (table, partition_spec_sql(spec))


def msck_repair(spark, table):
    LOG.info("MSCK REPAIR TABLE %s", table)
    spark.sql("MSCK REPAIR TABLE %s" % table)


def compute_stats_sql(table, spec=None):
    if spec:
        return "ANALYZE TABLE %s PARTITION (%s) COMPUTE STATISTICS" % (table, partition_spec_sql(spec))
    return "ANALYZE TABLE %s COMPUTE STATISTICS" % table


def latest_partition(spark, table):
    """Return the max value of the first partition column, or None."""
    if table not in PARTITION_COLUMNS:
        return None
    rows = spark.sql("SHOW PARTITIONS %s" % table).collect()
    values = [r[0].split("/")[0].split("=", 1)[1] for r in rows]
    return max(values) if values else None
