import os
import subprocess

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakeio.get_config import get_config
from lakeio.get_schema import get_schema, get_partition_columns


def _conform(df, table_name):
    schema = get_schema(table_name)
    exprs = []
    for field in schema.fields:
        if field.name in df.columns:
            exprs.append(F.col(field.name).cast(field.dataType).alias(field.name))
        else:
            exprs.append(F.lit(None).cast(field.dataType).alias(field.name))
    return df.select(*exprs)


def write_hive_table_from_schema(spark, df, table_name, mode="append"):
    """Conforms df to the catalog schema of table_name and inserts into the Hive table.

    Args:
        spark (SparkSession): Active session.
        df (DataFrame): Data to write.
        table_name (str): Qualified name such as 'SYNTH_MART.mart_rm_book'.
        mode (str): 'append' or 'overwrite' (dynamic partition overwrite).

    Returns:
        int: Number of columns written.
    """
    conformed = _conform(df, table_name)
    overwrite = mode == "overwrite"
    conformed.write.insertInto(table_name, overwrite=overwrite)
    return len(conformed.columns)


def write_table_from_schema(df, path, table_name, mode="overwrite"):
    """Writes df as parquet at path using the catalog schema and partition columns."""
    conformed = _conform(df, table_name)
    parts = get_partition_columns(table_name)
    writer = conformed.write.mode(mode)
    if parts:
        writer = writer.partitionBy(*parts)
    writer.parquet(path)
    return path


def set_data_config(spark, environment=None):
    cfg = get_config(environment)
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
    spark.conf.set("synthmart.data_mart_name", cfg["data_mart_name"])
    return cfg


def invalidate_impala(table_name, environment=None):
    """Runs INVALIDATE METADATA through impala-shell; prints only unless DRY_RUN=0."""
    cfg = get_config(environment)
    cmd = ["impala-shell", "-i", cfg["impala_host"], "-q", "INVALIDATE METADATA %s" % table_name]
    if os.getenv("DRY_RUN", "1") != "0":
        print("DRY_RUN: " + " ".join(cmd))
        return 0
    return subprocess.call(cmd)
