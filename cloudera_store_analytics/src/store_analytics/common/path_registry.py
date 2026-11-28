# -*- coding: utf-8 -*-
"""
HDFS path conventions of the Retail Analytics Data Mart.

All jobs build HDFS locations through :class:`HdfsPaths` (``SparkJob.paths``) so that the
layout below only exists in one place.  Roots come from the ``hdfs`` section of the
configuration; the defaults equal config/base.yaml.

==========================  ==============================================================
landing (SFTP push)         <landing_root>/<feed>/<yyyymmdd>/
control files               <control_root>/<feed>/<yyyymmdd>/<FEED_CODE>_<yyyymmdd>.ctl
                            (+ ``_SUCCESS`` and ``_INGEST_STATS.json`` in the same directory)
raw partitions              <raw_root>/<feed>/ingest_dt=YYYY-MM-DD/
                            clickstream: .../ingest_dt=YYYY-MM-DD/ingest_hour=HH/
                            inventory_snapshot: .../snapshot_dt=YYYY-MM-DD/
archive / reject            <archive_root>/<feed>/<yyyymmdd>/, <reject_root>/<feed>/<yyyymmdd>/
managed tables              <hive_warehouse_root>/<database>.db/<table>/
external core / features    <warehouse_root>/<layer>/<table>/
audit tables                <audit_root>/<table>/
watermarks                  <control_root>/watermarks/<job_name>.json
models                      <model_root>/<model_name>/<version>/
exports                     <export_root>/<name>/<yyyymmdd>/
checkpoints / scratch       <checkpoint_root>/<job_name>/, <tmp_root>/<job_name>/<run_id>/
deployed application        <app_root>/... (python/, sql/, oozie/, lib/, schemas/, secrets/)
==========================  ==============================================================

Directory dates are compact (``20240115``), partition values are ISO (``2024-01-15``).
Every method accepts ``datetime.date``/``datetime`` objects or ``YYYY-MM-DD`` /
``YYYYMMDD`` strings.

Paths are returned unqualified (``/data/...``); :meth:`HdfsPaths.qualify` prefixes the
HA nameservice for APIs that insist on a full URI (Hadoop FileSystem via py4j, Hive
``LOCATION`` clauses).
"""
import datetime
import logging
import posixpath
import re

logger = logging.getLogger(__name__)

PARTITION_DATE_FMT = "%Y-%m-%d"
DIR_DATE_FMT = "%Y%m%d"

DEFAULT_RAW_PARTITION_COLUMN = "ingest_dt"
HOURLY_PARTITION_COLUMN = "ingest_hour"
#: feeds whose raw table is not partitioned by ingest_dt
RAW_PARTITION_COLUMNS = {"inventory_snapshot": "snapshot_dt"}
HOURLY_FEEDS = ("clickstream",)

CONTROL_FILE_SUFFIX = ".ctl"
SUCCESS_MARKER = "_SUCCESS"
INGEST_STATS_FILE = "_INGEST_STATS.json"
WATERMARK_DIR_NAME = "watermarks"
FEATURE_METADATA_DIR_NAME = "_metadata"

#: Defaults of the ``hdfs`` config section (config/base.yaml).
DEFAULT_HDFS_SETTINGS = {
    "nameservice": "hdfs://nameservice1",
    "landing_root": "/data/synthmart/landing",
    "raw_root": "/data/synthmart/raw",
    "archive_root": "/data/synthmart/archive",
    "reject_root": "/data/synthmart/reject",
    "control_root": "/data/synthmart/control",
    "warehouse_root": "/data/synthmart/warehouse",
    "audit_root": "/data/synthmart/audit",
    "model_root": "/data/synthmart/models",
    "export_root": "/data/synthmart/exports",
    "checkpoint_root": "/data/synthmart/checkpoints",
    "tmp_root": "/data/synthmart/tmp",
    "app_root": "/apps/synthmart",
    "hive_warehouse_root": "/user/hive/warehouse",
}

_SCHEME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*:")
_AUTHORITY_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.\-]*)://([^/]*)(/.*)?$")
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9_.=+\-]+$")
_FEED_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
_UNSAFE_CHARS_RE = re.compile(r"[^A-Za-z0-9_.=+\-]")


# -------------------------------------------------------------------------------------------
# small helpers (module level so ingestion / monitoring code can reuse them)
# -------------------------------------------------------------------------------------------
def lookup_config_value(config, dotted_key, default=None):
    """Read ``dotted_key`` from a JobConfig, a nested dict or ``None``."""
    if config is None:
        return default
    if isinstance(config, dict):
        node = config
        for part in dotted_key.split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node
    getter = getattr(config, "get", None)
    if callable(getter):
        try:
            return getter(dotted_key, default)
        except Exception:  # partially populated configs in ad-hoc scripts
            return default
    return default


def to_date(value):
    """Coerce a date, datetime, ``YYYY-MM-DD``/``YYYYMMDD`` string or 8-digit int to a date."""
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if isinstance(value, str):
        text = value.strip()
        for fmt in (PARTITION_DATE_FMT, DIR_DATE_FMT):
            try:
                return datetime.datetime.strptime(text, fmt).date()
            except ValueError:
                continue
    raise ValueError("expected a date, 'YYYY-MM-DD' or 'YYYYMMDD', got %r" % (value,))


def date_dir(value):
    """Compact directory name of a business date: ``20240115``."""
    return to_date(value).strftime(DIR_DATE_FMT)


def partition_value(value):
    """ISO partition value of a business date: ``2024-01-15``."""
    return to_date(value).strftime(PARTITION_DATE_FMT)


def hour_value(hour):
    """Two-digit hour partition value; accepts 7, "7" and "07"."""
    try:
        number = int(str(hour).strip())
    except (TypeError, ValueError):
        raise ValueError("invalid hour %r" % (hour,))
    if number < 0 or number > 23:
        raise ValueError("hour out of range: %r" % (hour,))
    return "%02d" % number


def partition_dir_name(column, value):
    """``partition_dir_name("ingest_dt", date(2024, 1, 15)) == "ingest_dt=2024-01-15"``.

    Date-like values are normalised to ISO for ``*_dt`` columns, the hour column is zero
    padded, anything else (``snapshot_month=2024-01``, ``model_family=churn``) is kept.
    """
    col = _component(column, "partition column")
    if col == HOURLY_PARTITION_COLUMN:
        text = hour_value(value)
    elif isinstance(value, (datetime.date, datetime.datetime)) or col.endswith("_dt"):
        text = partition_value(value)
    else:
        text = _component(str(value), "partition value")
    return "%s=%s" % (col, text)


def is_qualified(path):
    """True for ``hdfs://...``, ``file:/...``, ``s3a://...`` and other URIs with a scheme."""
    return bool(path) and bool(_SCHEME_RE.match(str(path))) and not str(path).startswith("/")


def join_path(base, *parts):
    """Join HDFS path parts with single slashes, keeping a scheme/authority on ``base``."""
    pieces = [str(base).rstrip("/")]
    for part in parts:
        if part is None:
            continue
        text = str(part).strip("/")
        if text:
            pieces.append(text)
    joined = "/".join(pieces)
    return joined or "/"


def _component(value, what, sanitize=False):
    """Validate one path segment; ``sanitize`` replaces odd characters instead of failing."""
    if value is None:
        raise ValueError("%s must not be None" % what)
    text = str(value).strip()
    if sanitize:
        text = _UNSAFE_CHARS_RE.sub("_", text)
    if not text or text in (".", "..") or not _COMPONENT_RE.match(text):
        raise ValueError("invalid %s for an HDFS path: %r" % (what, value))
    return text


def _normalize_root(key, value):
    text = str(value).strip()
    if not text:
        raise ValueError("hdfs.%s must not be empty" % key)
    if is_qualified(text):
        return text.rstrip("/")
    if not text.startswith("/"):
        raise ValueError("hdfs.%s must be an absolute path, got %r" % (key, value))
    cleaned = posixpath.normpath("/" + text.lstrip("/"))
    return cleaned


def _normalize_nameservice(value):
    text = str(value or DEFAULT_HDFS_SETTINGS["nameservice"]).strip().rstrip("/")
    if "://" not in text:
        text = "hdfs://" + text
    return text


class HdfsPaths(object):
    """Resolved HDFS layout for one configuration (see the module docstring)."""

    def __init__(self, config=None):
        self._config = config
        roots = {}
        for key, default in DEFAULT_HDFS_SETTINGS.items():
            value = lookup_config_value(config, "hdfs.%s" % key, None)
            if value is None or (isinstance(value, str) and not value.strip()):
                value = default
            roots[key] = value
        self._nameservice = _normalize_nameservice(roots.pop("nameservice"))
        self._roots = dict((key, _normalize_root(key, value)) for key, value in roots.items())

    def __repr__(self):
        return "HdfsPaths(nameservice=%r, landing_root=%r, warehouse_root=%r)" % (
            self._nameservice, self._roots["landing_root"], self._roots["warehouse_root"])

    # -- roots -----------------------------------------------------------------------------
    @property
    def nameservice(self):
        """HA nameservice URI, ``hdfs://nameservice1``."""
        return self._nameservice

    def _root(key, doc):  # pylint: disable=no-self-argument
        return property(lambda self: self._roots[key], doc=doc)

    landing_root = _root("landing_root", "SFTP landing zone")
    raw_root = _root("raw_root", "external raw tables")
    archive_root = _root("archive_root", "landed files after a successful load")
    reject_root = _root("reject_root", "files / records rejected by validation")
    control_root = _root("control_root", "control files, ingest stats and watermarks")
    warehouse_root = _root("warehouse_root", "external core and feature tables")
    audit_root = _root("audit_root", "external audit tables")
    model_root = _root("model_root", "model artifacts by name and version")
    export_root = _root("export_root", "report and dataset exports")
    checkpoint_root = _root("checkpoint_root", "Spark checkpoints and resume state")
    tmp_root = _root("tmp_root", "per-run scratch space")
    app_root = _root("app_root", "deployed application (zip, jobs, sql, oozie, jars)")
    hive_warehouse_root = _root("hive_warehouse_root", "Hive managed table warehouse")
    del _root

    def as_dict(self):
        result = dict(self._roots)
        result["nameservice"] = self._nameservice
        return result

    # -- ingestion layout ------------------------------------------------------------------
    def landing_dir(self, feed, ingest_date):
        return join_path(self.landing_root, _component(feed, "feed"), date_dir(ingest_date))

    def landing_file(self, feed, ingest_date, file_name):
        return join_path(self.landing_dir(feed, ingest_date), _component(file_name, "file name"))

    def raw_table_dir(self, feed):
        return join_path(self.raw_root, _component(feed, "feed"))

    def raw_partition_dir(self, feed, ingest_date, hour=None, partition_col=None):
        """Raw partition directory of a feed.

        ``partition_col`` defaults to the feed's raw partition column (``snapshot_dt`` for
        inventory_snapshot, ``ingest_dt`` otherwise).  ``hour`` adds the hourly
        ``ingest_hour=HH`` level used by clickstream.
        """
        name = _component(feed, "feed")
        column = partition_col or RAW_PARTITION_COLUMNS.get(name, DEFAULT_RAW_PARTITION_COLUMN)
        path = join_path(self.raw_table_dir(name), partition_dir_name(column, ingest_date))
        if hour is not None:
            path = join_path(path, partition_dir_name(HOURLY_PARTITION_COLUMN, hour))
        elif name in HOURLY_FEEDS:
            logger.debug("raw_partition_dir(%s) without hour returns the daily parent directory", name)
        return path

    def archive_dir(self, feed, ingest_date):
        return join_path(self.archive_root, _component(feed, "feed"), date_dir(ingest_date))

    def reject_dir(self, feed, ingest_date):
        return join_path(self.reject_root, _component(feed, "feed"), date_dir(ingest_date))

    def control_dir(self, feed, ingest_date):
        return join_path(self.control_root, _component(feed, "feed"), date_dir(ingest_date))

    def control_file(self, feed, feed_code, ingest_date):
        """``<control_root>/<feed>/<yyyymmdd>/<FEED_CODE>_<yyyymmdd>.ctl``."""
        code = str(feed_code or "").strip().upper()
        if not _FEED_CODE_RE.match(code):
            raise ValueError("invalid feed code %r" % (feed_code,))
        file_name = "%s_%s%s" % (code, date_dir(ingest_date), CONTROL_FILE_SUFFIX)
        return join_path(self.control_dir(feed, ingest_date), file_name)

    def success_marker(self, feed, ingest_date):
        return join_path(self.control_dir(feed, ingest_date), SUCCESS_MARKER)

    def ingest_stats_file(self, feed, ingest_date):
        return join_path(self.control_dir(feed, ingest_date), INGEST_STATS_FILE)

    def watermark_dir(self):
        return join_path(self.control_root, WATERMARK_DIR_NAME)

    def watermark_file(self, job_name):
        return join_path(self.watermark_dir(), "%s.json" % _component(job_name, "job name"))

    # -- warehouse layout ------------------------------------------------------------------
    def database_name(self, layer):
        """Hive database of a layer, honouring ``hive.databases`` overrides."""
        key = str(layer).strip().lower()
        if key.startswith("synth_"):
            return key
        configured = lookup_config_value(self._config, "hive.databases.%s" % key, None)
        return str(configured) if configured else "synth_%s" % key

    def managed_table_dir(self, database, table):
        """``<hive_warehouse_root>/<database>.db/<table>`` (Hive managed tables)."""
        db = _component(str(database).lower(), "database")
        return join_path(self.hive_warehouse_root, "%s.db" % db, _component(str(table).lower(), "table"))

    def warehouse_table_dir(self, layer, table):
        """Storage directory of a non-raw table by layer.

        core/features are external tables under ``warehouse_root/<layer>``, audit tables
        live under ``audit_root``, stage and mart tables are Hive managed.
        """
        key = str(layer).strip().lower()
        if key.startswith("synth_"):
            key = key[len("synth_"):]
        name = _component(str(table).lower(), "table")
        if key in ("core", "features"):
            return join_path(self.warehouse_root, key, name)
        if key == "audit":
            return join_path(self.audit_root, name)
        if key in ("stage", "mart"):
            return self.managed_table_dir(self.database_name(key), name)
        if key == "raw":
            raise ValueError("raw tables are stored per feed - use raw_table_dir(feed)")
        raise ValueError("unknown layer %r" % (layer,))

    def feature_metadata_file(self, table, partition):
        """JSON written next to each feature partition by FeatureStoreWriter.

        ``partition`` is the partition spec as text (``snapshot_dt=2024-01-15``); nested
        specs are flattened with ``__``.
        """
        spec = "__".join(_component(piece, "partition spec") for piece in str(partition).strip("/").split("/"))
        return join_path(self.warehouse_root, "features", FEATURE_METADATA_DIR_NAME,
                         _component(table, "table"), "%s.json" % spec)

    # -- models, exports, scratch ----------------------------------------------------------
    def model_dir(self, model_name, version):
        return join_path(self.model_root, _component(model_name, "model name"), _component(version, "model version"))

    def model_artifact(self, model_name, version, file_name="model.pkl"):
        return join_path(self.model_dir(model_name, version), _component(file_name, "artifact name"))

    def export_dir(self, name, run_date):
        return join_path(self.export_root, _component(name, "export name"), date_dir(run_date))

    def checkpoint_dir(self, job_name):
        return join_path(self.checkpoint_root, _component(job_name, "job name"))

    def tmp_dir(self, job_name, run_id):
        # run ids embed timestamps; anything outside [A-Za-z0-9_.=+-] is replaced
        return join_path(self.tmp_root, _component(job_name, "job name"), _component(run_id, "run id", sanitize=True))

    def app_path(self, *parts):
        """Path below the deployed application root, e.g. ``app_path("lib", "x.jar")``."""
        segments = []
        for part in parts:
            for piece in str(part).split("/"):
                if piece:
                    segments.append(_component(piece, "application path segment"))
        return join_path(self.app_root, *segments)

    def schema_file(self, schema_name):
        """Deployed Avro schema, ``<app_root>/schemas/<name>.avsc``."""
        name = str(schema_name)
        if not name.endswith(".avsc"):
            name += ".avsc"
        return self.app_path("schemas", name)

    # -- qualification ---------------------------------------------------------------------
    def qualify(self, path):
        """Prefix the nameservice: ``/data/x`` -> ``hdfs://nameservice1/data/x``.

        Paths that already carry a scheme are returned unchanged; relative paths are
        rejected because they would resolve against the submitting user's home directory.
        """
        if path is None or not str(path).strip():
            raise ValueError("cannot qualify an empty path")
        text = str(path).strip()
        if is_qualified(text):
            return text
        if not text.startswith("/"):
            raise ValueError("cannot qualify relative HDFS path %r" % (path,))
        return self._nameservice + posixpath.normpath("/" + text.lstrip("/"))

    def unqualify(self, path):
        """Strip scheme and authority: ``hdfs://nameservice1/data/x`` -> ``/data/x``."""
        text = str(path).strip()
        match = _AUTHORITY_RE.match(text)
        if match:
            return match.group(3) or "/"
        if text.startswith("hdfs:/") or text.startswith("file:/"):
            return "/" + text.split(":", 1)[1].lstrip("/")
        return text


def get_paths(config=None):
    """Factory used by SparkJob and the standalone scripts."""
    return HdfsPaths(config)
