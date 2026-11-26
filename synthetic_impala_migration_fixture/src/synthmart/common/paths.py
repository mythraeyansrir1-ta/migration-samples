"""HDFS path conventions.

Every job builds paths through these helpers so the layout stays consistent:

    /data/landing/<source>/load_date=YYYY-MM-DD/      raw deliveries
    /data/curated/...                                 typed / conformed data
    /user/analytics/...                               features, models, scratch
    /warehouse/tablespace/{managed,external}/hive/    Hive warehouse
"""

NAMESERVICE = "hdfs://synthns"
LANDING_ROOT = "/data/landing"
ARCHIVE_ROOT = "/data/landing/_archive"
SCHEMA_ROOT = "/data/landing/_schemas"
CURATED_ROOT = "/data/curated"
EXPORT_ROOT = "/data/curated/exports"
ANALYTICS_ROOT = "/user/analytics"
FEATURE_ROOT = "/user/analytics/features"
MODEL_ROOT = "/user/analytics/models"
CHECKPOINT_ROOT = "/user/analytics/checkpoints"
WAREHOUSE_MANAGED = "/warehouse/tablespace/managed/hive"
WAREHOUSE_EXTERNAL = "/warehouse/tablespace/external/hive"


def hdfs_uri(path, nameservice=NAMESERVICE):
    if path.startswith("hdfs://"):
        return path
    return nameservice.rstrip("/") + "/" + path.lstrip("/")


def join(*parts):
    cleaned = [p.strip("/") for p in parts if p]
    prefix = "/" if parts and parts[0].startswith("/") else ""
    return prefix + "/".join(cleaned)


def partition_path(base, **partitions):
    """partition_path('/x', load_date='2024-01-31') -> '/x/load_date=2024-01-31'.

    Keyword order is preserved (Python 3.6+), matching the PARTITIONED BY order.
    """
    segments = ["%s=%s" % (k, v) for k, v in partitions.items()]
    return join(base, *segments)


def landing_path(source, load_date=None):
    base = join(LANDING_ROOT, source)
    return partition_path(base, load_date=load_date) if load_date else base


def archive_path(source, load_date):
    return partition_path(join(ARCHIVE_ROOT, source), load_date=load_date)


def curated_path(*parts):
    return join(CURATED_ROOT, *parts)


def feature_path(table, feature_date=None):
    base = join(FEATURE_ROOT, table)
    return partition_path(base, feature_date=feature_date) if feature_date else base


def export_path(name, run_date):
    return join(EXPORT_ROOT, name, "run_date=%s" % run_date)


def model_path(model_name, version):
    return join(MODEL_ROOT, model_name, version)


def checkpoint_path(job_name):
    return join(CHECKPOINT_ROOT, job_name)


def success_marker(path):
    return join(path, "_SUCCESS")
