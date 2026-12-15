"""Data-lake IO helpers: config, catalog schemas, secrets and Hive/parquet writers (one module)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
import csv
import os
import subprocess

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None


# -------------------- get_config --------------------
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

_DEFAULTS = {
    "dev": {
        "data_mart_name": "SYNTH_MART",
        "sql_server_host": "sqlsrv-mart-dev.synthcorp.invalid",
        "sql_server_db": "SynthIQ_Dev",
        "oracle_host": "ora-ledger-dev.synthcorp.invalid",
        "impala_host": "impala-dev.synthcorp.invalid",
        "vault_folder": "synthmart/dev",
        "service_user": "svc_synthmart_dev",
    },
    "prod": {
        "data_mart_name": "SYNTH_MART",
        "sql_server_host": "sqlsrv-mart-prod.synthcorp.invalid",
        "sql_server_db": "SynthIQ",
        "oracle_host": "ora-ledger-prod.synthcorp.invalid",
        "impala_host": "impala-prod.synthcorp.invalid",
        "vault_folder": "synthmart/prod",
        "service_user": "svc_synthmart_prod",
    },
}


def get_config(environment=None, config_dir=None):
    """Returns the environment config dict, reading config/<env>.yaml when present."""
    environment = environment or os.getenv("SQL_ENVIRONMENT", "dev")
    config_dir = config_dir or os.path.join(_REPO_ROOT, "config")
    cfg = dict(_DEFAULTS.get(environment, _DEFAULTS["dev"]))
    path = os.path.join(config_dir, "%s.yaml" % environment)
    if yaml is not None and os.path.exists(path):
        with open(path) as fh:
            cfg.update(yaml.safe_load(fh) or {})
    cfg["environment"] = environment
    return cfg


# -------------------- get_schema --------------------
_CATALOG = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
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


# -------------------- vault --------------------
def get_secret(username, folder, dl_environment, api_key_env_variable="SYNTH_VAULT_API_KEY"):
    """Looks up a password in the secret store (stubbed; never calls out).

    Args:
        username (str): Service account name.
        folder (str): Secret folder, e.g. 'synthmart/dev'.
        dl_environment (str): 'dev' or 'prod'.
        api_key_env_variable (str): Env var that would hold the vault API key.

    Returns:
        str: The secret. Always the CHANGE_ME placeholder in this repo.
    """
    _api_key = os.getenv(api_key_env_variable, "CHANGE_ME")
    print("get_secret: %s/%s (%s) -> placeholder" % (folder, username, dl_environment))
    return "CHANGE_ME"


# -------------------- io --------------------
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
