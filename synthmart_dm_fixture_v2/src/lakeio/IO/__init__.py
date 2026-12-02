"""Hive / parquet writers driven by schema yml (lakeio.config.get_schema)."""
from pyspark.sql import functions as F

from lakeio.config import find_table

_TYPES = {"string": "string", "double": "double", "int": "int", "bigint": "bigint", "date": "date",
          "timestamp": "timestamp", "float": "float", "boolean": "boolean"}


def write_hive_table_from_schema(df, database, table, schema_config, mode="append"):
    """Writes df into database.table using the field order and types of the schema yml.

    Column names are matched case-insensitively (Spark output is mixed case, the tables are lowercase).
    """
    tdef = find_table(schema_config, database, table)
    lower = {c.lower(): c for c in df.columns}
    cols = []
    for fld in tdef.get("fields", []) + tdef.get("partitions", []):
        name, typ = fld["name"], _TYPES.get(fld.get("type", "string"), fld.get("type", "string"))
        src = lower.get(name.lower())
        cols.append((F.col(src) if src else F.lit(None)).cast(typ).alias(name))
    out = df.select(*cols)
    out.write.insertInto("%s.%s" % (database, table), overwrite=(mode == "overwrite"))
    return out


def write_hive_table_external(df, database, table, partition_cols, mode="overwrite", location=None):
    location = location or "/tables/%s/%s" % (database.upper(), table)
    writer = df.write.mode(mode).format("parquet").option("path", location)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.saveAsTable("%s.%s" % (database, table))
    return location


def set_data_config(spark, config):
    """Returns (load_data_from, get_table_partitions, get_table_name, get_table_type) bound to config['sources']."""
    sources = config.get("sources", {})

    def get_table_name(source):
        return sources[source]["table"].replace(" ", "")

    def get_table_type(source):
        return sources[source].get("type", "hive")

    def get_table_partitions(source):
        col = sources[source].get("partition_col")
        if not col:
            return []
        return [r[0] for r in spark.sql("SHOW PARTITIONS %s" % get_table_name(source)).collect()]

    def load_data_from(source):
        df = spark.table(get_table_name(source))
        cols = sources[source].get("columns")
        return df.select(*cols) if cols else df

    return load_data_from, get_table_partitions, get_table_name, get_table_type
