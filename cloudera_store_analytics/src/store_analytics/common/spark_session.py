"""
SparkSession construction for store_analytics jobs (CDH 6.3, Spark 2.4 on YARN).

Spark settings for a job are layered (later wins)::

    _BASE_CONF                               safe defaults (UTC, snappy, dynamic overwrite)
    spark.* knobs                            base.yaml + environments/<env>.yaml
    spark.extra_conf                         base.yaml + environments/<env>.yaml
    Kerberos / Hive / YARN derived settings
    spark_profiles.profiles.<profile>        config/spark/job_profiles.yaml (+ env overrides)
    extra_conf argument                      caller specific (e.g. a heavy backfill chunk)

The profile is chosen as: explicit ``profile`` argument (``--spark-profile``) >
``spark_profiles.job_overrides[<job_name>]`` > the job class default > ``spark.default_profile``.

Application names follow ``synthmart-<env>-<job_name>`` so YARN, the Spark history server
and synth_audit.job_run_log line up.

Most jobs run through spark2-submit in client mode on the edge node, where settings that
only matter before the driver JVM starts (driver memory) are fixed by the submit command.
They are still emitted so ``python -m store_analytics.common.spark_session --job <name>``
can render the full ``--conf`` list for scripts/spark_submit_wrapper.sh.
"""
import argparse
import logging
import os
import sys
from collections import OrderedDict

from store_analytics.common.config_loader import as_job_config
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.logging_utils import set_spark_log_level

LOGGER = logging.getLogger(__name__)

DEFAULT_APP_PREFIX = "synthmart"
DEFAULT_PROFILE = "medium"
ENV_MASTER_OVERRIDE = "SA_SPARK_MASTER"
PY_FILES_ZIP = "python/store_analytics.zip"

_BASE_CONF = OrderedDict([
    ("spark.sql.session.timeZone", "UTC"),
    ("spark.sql.sources.partitionOverwriteMode", "dynamic"),
    ("spark.sql.parquet.compression.codec", "snappy"),
    ("spark.sql.hive.convertMetastoreParquet", "true"),
    ("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2"),
])

# keys that a profile must not override silently (they come from the environment)
_ENVIRONMENT_OWNED = ("spark.master", "spark.submit.deployMode", "spark.app.name")


def _session_builder():
    from pyspark.sql import SparkSession
    return SparkSession.builder


def _legacy_sql_classes():
    """(SparkConf, SparkContext, HiveContext) -- HiveContext only exists up to Spark 2.x APIs."""
    from pyspark import SparkConf, SparkContext
    from pyspark.sql import HiveContext
    return SparkConf, SparkContext, HiveContext


def _sql_context_class():
    from pyspark.sql import SQLContext
    return SQLContext


def _as_conf_value(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


# ---------------------------------------------------------------------------------------
# Naming and profiles
# ---------------------------------------------------------------------------------------
def build_app_name(job_name, config=None):
    """``build_fact_sales`` -> ``synthmart-prod-build_fact_sales`` (idempotent)."""
    cfg = as_job_config(config)
    prefix = cfg.get("spark.app_name_prefix", DEFAULT_APP_PREFIX) or DEFAULT_APP_PREFIX
    job_name = str(job_name or "adhoc").strip()
    if job_name.startswith(prefix + "-"):
        return job_name
    return "{}-{}-{}".format(prefix, cfg.env, job_name)


def job_name_from_app_name(app_name, config=None):
    """Inverse of :func:`build_app_name` (``synthmart-dev-stage_returns`` -> ``stage_returns``)."""
    cfg = as_job_config(config)
    prefix = "{}-{}-".format(cfg.get("spark.app_name_prefix", DEFAULT_APP_PREFIX), cfg.env)
    name = str(app_name or "")
    return name[len(prefix):] if name.startswith(prefix) else name


def available_profiles(config=None):
    cfg = as_job_config(config)
    return sorted((cfg.get("spark_profiles.profiles") or {}).keys())


def resolve_profile_name(job_name, config=None, requested=None, fallback=None):
    """Pick the Spark profile for ``job_name`` (see module docstring for the precedence)."""
    cfg = as_job_config(config)
    profiles = cfg.get("spark_profiles.profiles") or {}
    if requested:
        if profiles and requested not in profiles:
            raise ConfigError("unknown spark profile %r (known: %s)" % (requested, ", ".join(sorted(profiles))),
                              key="spark_profiles.profiles")
        return requested
    overrides = cfg.get("spark_profiles.job_overrides") or {}
    configured = overrides.get(job_name)
    if configured:
        if profiles and configured not in profiles:
            LOGGER.warning("job_overrides maps %s to unknown profile %r; ignoring", job_name, configured)
        else:
            return configured
    if fallback and (not profiles or fallback in profiles):
        return fallback
    return cfg.get("spark.default_profile", DEFAULT_PROFILE) or DEFAULT_PROFILE


def profile_settings(profile_name, config=None):
    """Spark properties of a profile as an ordered dict of strings ({} when undefined)."""
    cfg = as_job_config(config)
    profile = cfg.get("spark_profiles.profiles.%s" % profile_name) if profile_name else None
    if profile is None:
        if profile_name:
            LOGGER.warning("Spark profile %r not defined; using environment defaults only", profile_name)
        return OrderedDict()
    if not isinstance(profile, dict):
        raise ConfigError("spark profile %r must be a mapping" % profile_name)
    settings = OrderedDict()
    for key in sorted(profile):
        if profile[key] is None or not str(key).startswith("spark."):
            continue  # descriptive keys (description, notes) live next to the properties
        if key in _ENVIRONMENT_OWNED:
            LOGGER.warning("Profile %s sets %s, which is owned by the environment; ignored", profile_name, key)
            continue
        settings[key] = _as_conf_value(profile[key])
    return settings


# ---------------------------------------------------------------------------------------
# Derived settings
# ---------------------------------------------------------------------------------------
def kerberos_conf(config=None, deploy_mode=None, profile_name=None):
    """Principal/keytab for YARN token renewal.

    Client-mode jobs on the edge node use the ticket cache created by
    scripts/kinit_service_account.sh.  Cluster mode and the multi-day heavy jobs need the
    keytab so YARN can keep renewing HDFS/Hive delegation tokens.
    """
    cfg = as_job_config(config)
    conf = OrderedDict()
    if not cfg.get_bool("kerberos.enabled", False):
        return conf
    nameservice = cfg.get("hdfs.nameservice")
    if nameservice:
        conf["spark.yarn.access.hadoopFileSystems"] = nameservice
    mode = deploy_mode or cfg.get("spark.deploy_mode", "client")
    if mode == "cluster" or profile_name == "heavy" or cfg.get_bool("kerberos.use_keytab_in_spark", False):
        principal = cfg.get("kerberos.principal")
        keytab = cfg.get("kerberos.keytab")
        if not principal or not keytab:
            raise ConfigError("kerberos.principal and kerberos.keytab are required for %s mode" % mode)
        conf["spark.yarn.principal"] = principal
        conf["spark.yarn.keytab"] = keytab
    return conf


def hive_conf(config=None):
    """Metastore / warehouse settings applied when Hive support is enabled."""
    cfg = as_job_config(config)
    conf = OrderedDict()
    nameservice = cfg.get("hdfs.nameservice", "")
    warehouse = cfg.get("hdfs.hive_warehouse_root")
    if warehouse:
        conf["spark.sql.warehouse.dir"] = "{}{}".format(nameservice, warehouse) if warehouse.startswith("/") else warehouse
    uris = cfg.get("hive.metastore_uris")
    if uris:
        conf["spark.hadoop.hive.metastore.uris"] = ",".join(uris) if isinstance(uris, list) else str(uris)
    conf["spark.hadoop.hive.exec.dynamic.partition"] = "true"
    conf["spark.hadoop.hive.exec.dynamic.partition.mode"] = str(cfg.get("hive.dynamic_partition_mode", "nonstrict"))
    conf["spark.hadoop.hive.exec.max.dynamic.partitions"] = str(cfg.get("hive.max_dynamic_partitions", 5000))
    return conf


def py_files_hint(config=None):
    """HDFS location of the packaged code that executors need (``--py-files``)."""
    cfg = as_job_config(config)
    explicit = cfg.get("spark.py_files")
    if explicit:
        return explicit
    app_root = cfg.get("hdfs.app_root", "/apps/synthmart")
    return "{}{}/{}".format(cfg.get("hdfs.nameservice", ""), app_root, PY_FILES_ZIP)


def build_spark_conf(app_name, config=None, profile=None, extra_conf=None):
    """Return the ordered Spark properties (all string values) for ``app_name``.

    ``app_name`` may be the bare job name or an already prefixed application name.
    """
    cfg = as_job_config(config)
    job_name = job_name_from_app_name(app_name, cfg)
    profile_name = profile or resolve_profile_name(job_name, cfg)
    conf = OrderedDict(_BASE_CONF)
    conf["spark.app.name"] = build_app_name(job_name, cfg)

    master = cfg.get("spark.master")
    if master:
        conf["spark.master"] = master
    deploy_mode = cfg.get("spark.deploy_mode")
    if deploy_mode:
        conf["spark.submit.deployMode"] = deploy_mode
    queue = cfg.get("spark.yarn_queue")
    if queue:
        conf["spark.yarn.queue"] = queue
    partitions = cfg.get("spark.shuffle_partitions")
    if partitions:
        conf["spark.sql.shuffle.partitions"] = _as_conf_value(partitions)
    broadcast_mb = cfg.get("spark.broadcast_threshold_mb")
    if broadcast_mb is not None:
        conf["spark.sql.autoBroadcastJoinThreshold"] = str(int(float(broadcast_mb) * 1024 * 1024))
    overwrite_mode = cfg.get("spark.partition_overwrite_mode")
    if overwrite_mode:
        conf["spark.sql.sources.partitionOverwriteMode"] = overwrite_mode
    python_bin = cfg.get("spark.pyspark_python")
    if python_bin:
        conf["spark.yarn.appMasterEnv.PYSPARK_PYTHON"] = python_bin
        conf["spark.executorEnv.PYSPARK_PYTHON"] = python_bin
    conf["spark.yarn.tags"] = "synthmart,{},{}".format(cfg.env, job_name)

    for key, value in (cfg.get("spark.extra_conf") or {}).items():
        if value is not None:
            conf[key] = _as_conf_value(value)

    conf.update(kerberos_conf(cfg, deploy_mode, profile_name))
    if cfg.get_bool("spark.enable_hive_support", True):
        conf.update(hive_conf(cfg))
    if cfg.get("spark.py_files"):
        conf["spark.submit.pyFiles"] = cfg.get("spark.py_files")

    conf.update(profile_settings(profile_name, cfg))
    for key, value in (extra_conf or {}).items():
        if value is None:
            conf.pop(key, None)
        else:
            conf[key] = _as_conf_value(value)
    conf["spark.synthmart.profile"] = profile_name
    return conf


def render_submit_args(conf):
    """``--conf`` arguments for spark2-submit (app name and master are passed separately)."""
    args = []
    for key, value in conf.items():
        if key in ("spark.app.name", "spark.master", "spark.submit.deployMode"):
            continue
        args.extend(["--conf", "{}={}".format(key, value)])
    return args


# ---------------------------------------------------------------------------------------
# Sessions
# ---------------------------------------------------------------------------------------
def get_spark_session(app_name, config=None, profile=None, enable_hive=None, extra_conf=None):
    """Create (or reuse) the SparkSession for a job."""
    cfg = as_job_config(config)
    conf = build_spark_conf(app_name, cfg, profile=profile, extra_conf=extra_conf)
    if enable_hive is None:
        enable_hive = cfg.get_bool("spark.enable_hive_support", True)
    master_override = os.environ.get(ENV_MASTER_OVERRIDE)
    if master_override:
        LOGGER.info("Using %s=%s instead of spark.master=%s", ENV_MASTER_OVERRIDE, master_override,
                    conf.get("spark.master"))
        conf["spark.master"] = master_override

    builder = _session_builder().appName(conf["spark.app.name"])
    for key, value in conf.items():
        if key != "spark.app.name":
            builder = builder.config(key, value)
    if enable_hive:
        builder = builder.enableHiveSupport()
    try:
        spark = builder.getOrCreate()
    except Exception as exc:
        if enable_hive and "Hive classes are not found" in str(exc):
            raise ConfigError("Spark was started without Hive classes; run on a CDH gateway host or set "
                              "spark.enable_hive_support=false for local runs")
        raise

    level = cfg.get("spark.log_level")
    if level:
        set_spark_log_level(spark, level)
    LOGGER.info("SparkSession ready: app=%s profile=%s queue=%s hive=%s shuffle_partitions=%s",
                conf["spark.app.name"], conf.get("spark.synthmart.profile"), conf.get("spark.yarn.queue"),
                bool(enable_hive), conf.get("spark.sql.shuffle.partitions"))
    if conf.get("spark.master", "").startswith("yarn") and not conf.get("spark.submit.pyFiles"):
        LOGGER.debug("Executors import store_analytics from --py-files %s", py_files_hint(cfg))
    return spark


def get_legacy_contexts(app_name, config=None):
    """``(SparkContext, HiveContext)`` for the pre-2.0 style jobs still living in legacy/.

    New code must use :func:`get_spark_session`; HiveContext is gone in Spark 3.
    """
    cfg = as_job_config(config)
    spark_conf_cls, spark_context_cls, hive_context_cls = _legacy_sql_classes()
    conf_map = build_spark_conf(app_name, cfg)
    spark_conf = spark_conf_cls().setAppName(conf_map["spark.app.name"])
    for key, value in conf_map.items():
        if key != "spark.app.name":
            spark_conf.set(key, value)
    sc = spark_context_cls.getOrCreate(conf=spark_conf)
    hive_context = hive_context_cls(sc)
    hive_context.setConf("hive.exec.dynamic.partition", "true")
    hive_context.setConf("hive.exec.dynamic.partition.mode", str(cfg.get("hive.dynamic_partition_mode", "nonstrict")))
    hive_context.setConf("hive.exec.max.dynamic.partitions", str(cfg.get("hive.max_dynamic_partitions", 5000)))
    LOGGER.warning("Legacy HiveContext created for %s; migrate this job to SparkSession", conf_map["spark.app.name"])
    return sc, hive_context


def get_sql_context(spark_or_sc):
    """SQLContext over an existing SparkSession or SparkContext (legacy helpers expect one)."""
    sql_context_cls = _sql_context_class()
    if hasattr(spark_or_sc, "sparkContext") and hasattr(spark_or_sc, "sql"):
        return sql_context_cls(spark_or_sc.sparkContext, spark_or_sc)
    return sql_context_cls.getOrCreate(spark_or_sc)


def stop_spark_session(spark):
    """Stop ``spark`` quietly; returns True when a session was stopped."""
    if spark is None:
        return False
    try:
        spark.stop()
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.warning("Error while stopping Spark: %s", exc)
        return False
    LOGGER.info("SparkSession stopped")
    return True


def session_summary(spark):
    """Small dict describing a running session (logged at job start, used in audit metrics)."""
    summary = {}
    try:
        context = spark.sparkContext
        summary["application_id"] = context.applicationId
        summary["master"] = context.master
        summary["spark_version"] = spark.version
        summary["queue"] = spark.conf.get("spark.yarn.queue", None)
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.debug("Could not summarize Spark session: %s", exc)
    return summary


def main(argv=None):
    """Print the resolved Spark properties for a job (consumed by spark_submit_wrapper.sh)."""
    parser = argparse.ArgumentParser(description="Render Spark configuration for a store_analytics job")
    parser.add_argument("--job", required=True, help="job_name, e.g. build_fact_sales")
    parser.add_argument("--env", default=None)
    parser.add_argument("--config-dir", default=None)
    parser.add_argument("--spark-profile", default=None)
    parser.add_argument("--format", choices=("submit", "properties"), default="submit")
    args = parser.parse_args(argv)
    from store_analytics.common.config_loader import load_config
    cfg = load_config(args.env, args.config_dir)
    conf = build_spark_conf(args.job, cfg, profile=resolve_profile_name(args.job, cfg, args.spark_profile))
    if args.format == "submit":
        sys.stdout.write(" ".join("'{}'".format(arg) if " " in arg else arg for arg in render_submit_args(conf)))
        sys.stdout.write("\n")
    else:
        for key, value in conf.items():
            sys.stdout.write("{} {}\n".format(key, value))
    return 0


if __name__ == "__main__":
    sys.exit(main())
