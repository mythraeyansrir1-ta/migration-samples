import csv
import os

from pyspark.sql import types as T

_CATALOG = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
    "synthetic_table_catalog.csv",
)

_TYPE_MAP = {
    "string": T.StringType,
    "int": T.IntegerType,
    "bigint": T.LongType,
    "smallint": T.ShortType,
    "tinyint": T.ByteType,
    "float": T.FloatType,
    "double": T.DoubleType,
    "date": T.DateType,
    "timestamp": T.TimestampType,
    "boolean": T.BooleanType,
}


def _to_spark_type(hive_type):
    hive_type = hive_type.strip().lower()
    if hive_type.startswith("decimal"):
        p, s = hive_type[hive_type.index("(") + 1:-1].split(",")
        return T.DecimalType(int(p), int(s))
    return _TYPE_MAP[hive_type]()


def load_catalog(path=_CATALOG):
    with open(path) as fh:
        return {row["qualified_name"].upper(): row for row in csv.DictReader(fh)}


def get_schema(table_name, include_partitions=True, path=_CATALOG):
    """Returns the StructType for a catalog table such as 'SYNTH_CORE.core_daily_balances'."""
    row = load_catalog(path)[table_name.upper()]
    specs = [c for c in row["columns"].split("|") if c]
    if include_partitions and row["partition_columns"]:
        specs += row["partition_columns"].split("|")
    fields = []
    for spec in specs:
        name, typ = spec.split(":", 1)
        fields.append(T.StructField(name, _to_spark_type(typ), True))
    return T.StructType(fields)


def get_partition_columns(table_name, path=_CATALOG):
    row = load_catalog(path)[table_name.upper()]
    return [p.split(":")[0] for p in row["partition_columns"].split("|") if p]
