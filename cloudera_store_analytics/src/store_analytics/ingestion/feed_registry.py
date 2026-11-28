"""
Feed definitions for the file-based landing feeds and the JDBC extracts.

Every upstream feed is described once in ``config/feeds.yaml`` (section ``feeds``) and
parsed into a :class:`FeedSpec`; the JDBC extracts live in the ``jdbc_extracts`` section
and become :class:`JdbcExtractSpec` objects.  Ingestion jobs, the landing validator, the
raw partition registrar, the row-count reconciler and scripts/validate_landing_files.py all
go through :func:`load_feed_specs` / :func:`get_feed_spec`, so a feed's file pattern or
partition scheme is only ever defined in one place.

The defaults below mirror the interface agreements with the source teams (see
docs/pipelines.md); configuration values win, the defaults only fill gaps so that an old
feeds.yaml on an edge node does not break a newer code drop.
"""
import collections
import datetime
import logging
import re

from store_analytics.common.exceptions import ConfigError

LOG = logging.getLogger(__name__)

#: feed name -> FEED_CODE used in control file names and control records
FEED_CODES = collections.OrderedDict([
    ("pos_transactions", "POS_TXN"),
    ("pos_line_items", "POS_LINE"),
    ("ecom_orders", "ECOM_ORDERS"),
    ("clickstream", "CLICKSTREAM"),
    ("customer_master", "CUST_CDC"),
    ("loyalty_events", "LOYALTY_EVENTS"),
    ("product_catalog", "PRODUCT_CATALOG"),
    ("price_history", "PRICE_CHANGES"),
    ("inventory_snapshot", "WMS_INV_SNAP"),
    ("shipments", "SHIPMENTS"),
    ("promotions", "PROMOTIONS"),
    ("returns", "RETURNS"),
])

#: landing file name patterns as agreed with the source teams (full match on the base name)
DEFAULT_FILE_PATTERNS = {
    "pos_transactions": r"POS_TXN_S\d{4}_\d{8}\.csv(\.gz)?",
    "pos_line_items": r"POS_LINE_S\d{4}_\d{8}\.csv(\.gz)?",
    "ecom_orders": r"ECOM_ORDERS_\d{8}(_\d{2})?\.json(\.gz)?",
    "clickstream": r"CLICKSTREAM_\d{8}_\d{2}\.json(\.gz)?",
    "customer_master": r"CUST_CDC_\d{8}\.dat(\.gz)?",
    "loyalty_events": r"LOYALTY_EVENTS_\d{8}\.(avro|json)",
    "product_catalog": r"PRODUCT_CATALOG_\d{8}\.csv",
    "price_history": r"PRICE_CHANGES_\d{8}\.csv",
    "inventory_snapshot": r"WMS_INV_SNAP_\d{8}\.txt",
    "shipments": r"SHIPMENTS_\d{8}\.csv",
    "promotions": r"PROMOTIONS_\d{8}\.json",
    "returns": r"RETURNS_\d{8}\.dat",
}

FILE_FORMATS = ("delimited", "json", "avro", "csv_quoted", "fixed_width")
PARTITION_SCHEMES = ("daily", "hourly", "snapshot")
PUBLISH_MODES = ("move", "rewrite", "auto")
COMPRESSIONS = (None, "none", "gzip", "auto")
JDBC_SOURCES = ("crm", "erp", "finance")

_FEED_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_FEED_CODE_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")
_TABLE_RE = re.compile(r"^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$")
_FILE_DATE_RE = re.compile(r"_(\d{8})(?:_(\d{2}))?(?:_|\.)")
_STORE_IN_NAME_RE = re.compile(r"_(S\d{4})_")

_DEFAULTS = {
    "source_system": None,
    "delimiter": None,
    "has_header": False,
    "compression": "auto",
    "control_file": False,
    "partition_scheme": "daily",
    "partition_column": "ingest_dt",
    "min_expected_records": 1,
    "max_reject_pct": 1.0,
    "archive_after_load": True,
    "owner": "retail-data-engineering",
    "sla_hour_utc": 4,
    "publish_mode": "auto",
    "required_columns": (),
    "verify_md5": True,
    "optional": False,
}


def _as_bool(value, default=False):
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("true", "yes", "y", "1", "on"):
        return True
    if text in ("false", "no", "n", "0", "off"):
        return False
    raise ConfigError("expected a boolean, got %r" % (value,))


def _as_date(value):
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    text = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise ValueError("expected a date, got %r" % (value,))


def _section(config, key):
    """``config[key]`` for a JobConfig, a plain dict or None (always returns a dict)."""
    if config is None:
        return {}
    getter = getattr(config, "get", None)
    value = getter(key) if callable(getter) else None
    if value is None:
        return {}
    if hasattr(value, "as_dict"):
        value = value.as_dict()
    if not isinstance(value, dict):
        raise ConfigError("configuration section %r must be a mapping" % key, key=key)
    return value


class FeedSpec(object):
    """One landing feed (see the ``feeds`` section of config/feeds.yaml)."""

    FIELDS = ("name", "feed_code", "source_system", "landing_subdir", "file_pattern", "file_format",
              "delimiter", "has_header", "compression", "control_file", "raw_table", "partition_scheme",
              "partition_column", "schema", "min_expected_records", "max_reject_pct", "archive_after_load",
              "owner", "sla_hour_utc", "publish_mode", "required_columns", "verify_md5", "optional")

    def __init__(self, name, **values):
        self.name = name
        for field in self.FIELDS[1:]:
            setattr(self, field, values.get(field))
        self.extra = dict((k, v) for k, v in values.items() if k not in self.FIELDS)
        self._regex = None

    # -- construction --------------------------------------------------------------------
    @classmethod
    def from_dict(cls, name, data):
        """Build a spec from its feeds.yaml entry, filling interface defaults."""
        if not isinstance(data, dict):
            raise ConfigError("feeds.%s must be a mapping, got %s" % (name, type(data).__name__),
                              key="feeds.%s" % name)
        values = dict(_DEFAULTS)
        values.update(dict((k, v) for k, v in data.items() if v is not None))
        values.setdefault("feed_code", FEED_CODES.get(name))
        values.setdefault("file_pattern", DEFAULT_FILE_PATTERNS.get(name))
        values.setdefault("landing_subdir", name)
        values.setdefault("schema", name)
        if not values.get("raw_table"):
            try:
                from store_analytics.common.schema_registry import RAW_FEED_TABLES
                values["raw_table"] = RAW_FEED_TABLES.get(name)
            except ImportError:  # pragma: no cover - registry ships with the package
                values["raw_table"] = None
        values["has_header"] = _as_bool(values.get("has_header"))
        values["control_file"] = _as_bool(values.get("control_file"))
        values["archive_after_load"] = _as_bool(values.get("archive_after_load"), True)
        values["verify_md5"] = _as_bool(values.get("verify_md5"), True)
        values["optional"] = _as_bool(values.get("optional"))
        values["min_expected_records"] = int(values.get("min_expected_records") or 0)
        values["max_reject_pct"] = float(values.get("max_reject_pct") or 0.0)
        values["sla_hour_utc"] = int(values.get("sla_hour_utc") or 0)
        values["required_columns"] = tuple(values.get("required_columns") or ())
        if values.get("partition_scheme") == "snapshot" and values.get("partition_column") == "ingest_dt":
            values["partition_column"] = "snapshot_dt"
        spec = cls(name, **values)
        return spec

    def validate(self):
        """Raise ConfigError on an inconsistent definition; returns self for chaining."""
        key = "feeds.%s" % self.name
        problems = []
        if not _FEED_NAME_RE.match(self.name or ""):
            problems.append("invalid feed name")
        if not self.feed_code or not _FEED_CODE_RE.match(str(self.feed_code)):
            problems.append("feed_code %r must be upper case" % (self.feed_code,))
        expected_code = FEED_CODES.get(self.name)
        if expected_code and self.feed_code != expected_code:
            problems.append("feed_code %s differs from the interface agreement (%s)" % (self.feed_code, expected_code))
        if self.file_format not in FILE_FORMATS:
            problems.append("file_format %r not in %s" % (self.file_format, ", ".join(FILE_FORMATS)))
        if self.file_format in ("delimited", "csv_quoted") and not self.delimiter:
            problems.append("delimited feeds need a delimiter")
        if self.file_format in ("json", "avro", "fixed_width") and self.has_header:
            problems.append("%s files cannot carry a header row" % self.file_format)
        if self.partition_scheme not in PARTITION_SCHEMES:
            problems.append("partition_scheme %r not in %s" % (self.partition_scheme, ", ".join(PARTITION_SCHEMES)))
        if self.publish_mode not in PUBLISH_MODES:
            problems.append("publish_mode %r not in %s" % (self.publish_mode, ", ".join(PUBLISH_MODES)))
        if self.compression not in COMPRESSIONS:
            problems.append("compression %r not supported" % (self.compression,))
        if not self.raw_table or not _TABLE_RE.match(str(self.raw_table)):
            problems.append("raw_table %r is not a db.table name" % (self.raw_table,))
        if not 0.0 <= float(self.max_reject_pct) <= 100.0:
            problems.append("max_reject_pct must be a percentage")
        if not 0 <= int(self.sla_hour_utc) <= 23:
            problems.append("sla_hour_utc must be 0-23")
        try:
            self.regex
        except re.error as exc:
            problems.append("file_pattern does not compile: %s" % exc)
        if problems:
            raise ConfigError("invalid feed definition %s: %s" % (self.name, "; ".join(problems)), key=key)
        return self

    # -- file names ----------------------------------------------------------------------
    @property
    def regex(self):
        if self._regex is None:
            self._regex = re.compile(r"^(?:%s)$" % self.file_pattern)
        return self._regex

    def matches(self, file_name):
        """True when the base name of ``file_name`` follows the feed's naming pattern."""
        base = str(file_name).rstrip("/").rsplit("/", 1)[-1]
        return bool(self.regex.match(base))

    def control_file_name(self, ingest_date):
        """``POS_TXN_20240115.ctl``."""
        return "%s_%s.ctl" % (self.feed_code, _as_date(ingest_date).strftime("%Y%m%d"))

    @staticmethod
    def file_date(file_name):
        """Business date embedded in a landing file name (``None`` when absent)."""
        base = str(file_name).rsplit("/", 1)[-1]
        match = _FILE_DATE_RE.search(base)
        if not match:
            return None
        try:
            return datetime.datetime.strptime(match.group(1), "%Y%m%d").date()
        except ValueError:
            return None

    @staticmethod
    def file_hour(file_name):
        """Two-digit delivery hour of hourly files (``CLICKSTREAM_20240115_09.json`` -> ``"09"``)."""
        base = str(file_name).rsplit("/", 1)[-1]
        match = _FILE_DATE_RE.search(base)
        if not match or match.group(2) is None:
            return None
        return match.group(2)

    @staticmethod
    def store_from_file_name(file_name):
        """Store id of the per-store POS files (``POS_TXN_S0101_20240115.csv`` -> ``S0101``)."""
        match = _STORE_IN_NAME_RE.search(str(file_name).rsplit("/", 1)[-1])
        return match.group(1) if match else None

    def is_compressed(self, file_name):
        return str(file_name).lower().endswith((".gz", ".bz2", ".snappy"))

    # -- partitions ------------------------------------------------------------------------
    @property
    def is_hourly(self):
        return self.partition_scheme == "hourly"

    @property
    def is_snapshot(self):
        return self.partition_scheme == "snapshot"

    def partition_spec(self, ingest_date, hour=None):
        """Ordered raw partition spec, e.g. ``{"ingest_dt": "2024-01-15", "ingest_hour": "09"}``."""
        spec = collections.OrderedDict([(self.partition_column, _as_date(ingest_date).strftime("%Y-%m-%d"))])
        if self.is_hourly:
            if hour is None:
                raise ValueError("hourly feed %s needs an hour for its partition spec" % self.name)
            spec["ingest_hour"] = "%02d" % int(hour)
        return spec

    def is_due(self, now_utc):
        """True once the SLA hour has passed for the business day before ``now_utc``."""
        return now_utc.hour >= int(self.sla_hour_utc)

    def resolve_publish_mode(self, reject_count):
        """``move`` keeps landed bytes; ``rewrite`` writes only valid records to raw.

        ``auto`` rewrites JSON feeds that have rejects (a malformed line breaks the Hive
        JsonSerDe for the whole partition) and moves everything else as delivered.
        """
        if self.publish_mode != "auto":
            return self.publish_mode
        if reject_count and self.file_format == "json":
            return "rewrite"
        return "move"

    def to_dict(self):
        result = collections.OrderedDict((field, getattr(self, field)) for field in self.FIELDS)
        result["required_columns"] = list(self.required_columns or ())
        result.update(self.extra)
        return result

    def get(self, key, default=None):
        """Feed-specific extra settings (``max_orphan_pct``, ``late_window_days`` ...)."""
        if key in self.FIELDS:
            value = getattr(self, key)
            return default if value is None else value
        return self.extra.get(key, default)

    def __repr__(self):
        return "<FeedSpec %s code=%s format=%s raw=%s>" % (self.name, self.feed_code, self.file_format,
                                                          self.raw_table)


def load_feed_specs(config, validate=True):
    """All configured feeds as ``OrderedDict{name: FeedSpec}`` (config order)."""
    section = _section(config, "feeds")
    if not section:
        raise ConfigError("no feeds configured (config/feeds.yaml missing?)", key="feeds")
    specs = collections.OrderedDict()
    for name, data in section.items():
        if str(name).startswith("_"):
            continue  # YAML anchors / shared defaults
        spec = FeedSpec.from_dict(str(name), data)
        if validate:
            spec.validate()
        specs[spec.name] = spec
    unknown = [name for name in specs if name not in FEED_CODES]
    if unknown:
        LOG.warning("Feeds without an interface agreement entry: %s", ", ".join(unknown))
    return specs


def get_feed_spec(name, config, validate=True):
    """The :class:`FeedSpec` of one feed; raises ConfigError for unknown feeds."""
    specs = load_feed_specs(config, validate=validate)
    key = str(name).strip().lower()
    if key not in specs:
        raise ConfigError("unknown feed %r (configured: %s)" % (name, ", ".join(specs)), key="feeds.%s" % key)
    return specs[key]


def feed_for_file(file_name, specs):
    """The spec whose pattern matches ``file_name`` (``None`` when no feed claims it)."""
    for spec in specs.values():
        if spec.matches(file_name):
            return spec
    return None


def feeds_with_control_files(config):
    return [spec.name for spec in load_feed_specs(config).values() if spec.control_file]


# ---------------------------------------------------------------------------------------------
# JDBC extracts
# ---------------------------------------------------------------------------------------------
class JdbcExtractSpec(object):
    """One JDBC extract (section ``jdbc_extracts`` of config/feeds.yaml)."""

    FIELDS = ("name", "source", "source_table", "target_table", "target_path", "partition_column",
              "num_partitions", "lower_bound", "upper_bound", "fetchsize", "incremental_column",
              "lookback_days", "min_expected_rows", "max_drop_pct")

    def __init__(self, name, **values):
        self.name = name
        for field in self.FIELDS[1:]:
            setattr(self, field, values.get(field))
        self.extra = dict((k, v) for k, v in values.items() if k not in self.FIELDS)

    @classmethod
    def from_dict(cls, name, data):
        if not isinstance(data, dict):
            raise ConfigError("jdbc_extracts.%s must be a mapping" % name, key="jdbc_extracts.%s" % name)
        values = dict(data)
        for key in ("num_partitions", "fetchsize", "lookback_days", "min_expected_rows"):
            if values.get(key) is not None:
                values[key] = int(values[key])
        if values.get("max_drop_pct") is not None:
            values["max_drop_pct"] = float(values["max_drop_pct"])
        return cls(str(name), **values)

    def validate(self):
        key = "jdbc_extracts.%s" % self.name
        problems = []
        if self.source not in JDBC_SOURCES:
            problems.append("source %r not in %s" % (self.source, ", ".join(JDBC_SOURCES)))
        if not self.source_table:
            problems.append("source_table is required")
        if bool(self.target_table) == bool(self.target_path):
            problems.append("exactly one of target_table / target_path is required")
        if self.target_table and not _TABLE_RE.match(str(self.target_table)):
            problems.append("target_table %r is not a db.table name" % (self.target_table,))
        if self.partition_column:
            if not self.num_partitions or self.num_partitions < 1:
                problems.append("partition_column needs num_partitions >= 1")
            if self.lower_bound is None or self.upper_bound is None:
                problems.append("partition_column needs lower_bound and upper_bound")
        if problems:
            raise ConfigError("invalid JDBC extract %s: %s" % (self.name, "; ".join(problems)), key=key)
        return self

    @property
    def is_partitioned_read(self):
        return bool(self.partition_column)

    def get(self, key, default=None):
        if key in self.FIELDS:
            value = getattr(self, key)
            return default if value is None else value
        return self.extra.get(key, default)

    def to_dict(self):
        result = collections.OrderedDict((field, getattr(self, field)) for field in self.FIELDS)
        result.update(self.extra)
        return result

    def __repr__(self):
        return "<JdbcExtractSpec %s %s:%s -> %s>" % (self.name, self.source, self.source_table,
                                                    self.target_table or self.target_path)


def load_jdbc_extract_specs(config, validate=True):
    section = _section(config, "jdbc_extracts")
    specs = collections.OrderedDict()
    for name, data in section.items():
        spec = JdbcExtractSpec.from_dict(name, data)
        if validate:
            spec.validate()
        specs[spec.name] = spec
    return specs


def get_jdbc_extract_spec(name, config, validate=True):
    specs = load_jdbc_extract_specs(config, validate=validate)
    if name not in specs:
        raise ConfigError("unknown JDBC extract %r (configured: %s)" % (name, ", ".join(specs) or "none"),
                          key="jdbc_extracts.%s" % name)
    return specs[name]
