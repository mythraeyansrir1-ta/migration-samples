"""
Logging setup shared by all jobs and runners.

Python logging on the driver goes to stderr, which Oozie captures in the launcher log and
YARN aggregates for the application.  Every record carries ``job_name`` and ``run_id``
attributes (bound with :class:`JobLogContext`) so one run can be grepped out of an
aggregated multi-gigabyte log::

    yarn logs -applicationId <app> | grep 'run_id=build_fact_sales-20240115'

:func:`configure_logging` applies ``config/logging/logging.yaml`` through
``logging.config.dictConfig`` and falls back to an equivalent basic setup when the file
is missing or broken -- a logging problem must never stop a production load.
Spark's own JVM logging is configured separately by config/logging/log4j.properties.
"""
import logging
import logging.config
import os
import threading
import time

import yaml

LOGGER = logging.getLogger(__name__)

DEFAULT_FORMAT = "%(asctime)s %(levelname)-7s [%(name)s] [job=%(job_name)s run_id=%(run_id)s] %(message)s"
DEFAULT_DATEFMT = "%Y-%m-%d %H:%M:%S"
DEFAULT_LEVEL = "INFO"
PACKAGE_LOGGER = "store_analytics"
CONTEXT_FIELDS = ("job_name", "run_id")
NOISY_LOGGERS = {"py4j": "WARNING", "py4j.java_gateway": "ERROR", "urllib3": "WARNING", "requests": "WARNING"}
SPARK_LOG_LEVELS = ("ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN")

_state = threading.local()
_configure_lock = threading.Lock()
_configured_with = None
_factory_installed = False


# ---------------------------------------------------------------------------------------
# Job context
# ---------------------------------------------------------------------------------------
def _context_stack():
    stack = getattr(_state, "stack", None)
    if stack is None:
        stack = []
        _state.stack = stack
    return stack


def current_context():
    """Fields bound by the innermost active :class:`JobLogContext` of this thread."""
    stack = _context_stack()
    return dict(stack[-1]) if stack else {}


class JobLogContext(object):
    """Bind ``job_name``/``run_id`` (and optional extra fields) to log records of this thread.

    Usage::

        with JobLogContext("build_dim_store", run_id, pipeline="reference_data"):
            LOGGER.info("loading")   # ... [job=build_dim_store run_id=...] loading

    Contexts nest; leaving one restores the previous binding.  The ingest orchestrator
    runs feeds on a thread pool, so the binding is thread-local.
    """

    def __init__(self, job_name, run_id, **fields):
        self.fields = dict(fields)
        self.fields["job_name"] = job_name or "-"
        self.fields["run_id"] = run_id or "-"

    def __enter__(self):
        _install_record_factory()
        _context_stack().append(self.fields)
        return self

    def __exit__(self, exc_type, exc_value, tb):
        stack = _context_stack()
        for index in range(len(stack) - 1, -1, -1):
            if stack[index] is self.fields:
                del stack[index]
                break
        return False

    def adapter(self, logger):
        """LoggerAdapter carrying this context explicitly (for code logging from other threads)."""
        return logging.LoggerAdapter(logger, dict(self.fields))


class JobContextFilter(logging.Filter):
    """Handler filter guaranteeing ``job_name``/``run_id`` exist on every record.

    Referenced from logging.yaml; records created outside any job context get ``-``.
    """

    def filter(self, record):
        context = current_context()
        for field in CONTEXT_FIELDS:
            if getattr(record, field, None) in (None, ""):
                setattr(record, field, context.get(field, "-"))
        for key, value in context.items():
            if not hasattr(record, key):
                setattr(record, key, value)
        return True


def _install_record_factory():
    """Wrap the LogRecord factory once so context fields are set at record creation."""
    global _factory_installed
    if _factory_installed:
        return
    previous = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        record = previous(*args, **kwargs)
        context = current_context()
        for field in CONTEXT_FIELDS:
            if not hasattr(record, field):
                setattr(record, field, context.get(field, "-"))
        return record

    logging.setLogRecordFactory(factory)
    _factory_installed = True


# ---------------------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------------------
def _normalize_level(level):
    if level is None:
        return None
    if isinstance(level, int):
        return logging.getLevelName(level)
    text = str(level).strip().upper()
    if text == "WARN":
        text = "WARNING"
    if text not in ("CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG", "NOTSET"):
        raise ValueError("unknown log level %r" % (level,))
    return text


def _config_value(config, key, default=None):
    if config is None:
        return default
    getter = getattr(config, "get", None)
    if getter is None:
        return default
    if isinstance(config, dict):
        node = config
        for part in key.split("."):
            if not isinstance(node, dict) or part not in node:
                return default
            node = node[part]
        return node
    return getter(key, default)


def logging_config_path(config=None):
    """Location of logging.yaml: ``logging.config_file`` relative to the config directory."""
    relative = _config_value(config, "logging.config_file", os.path.join("logging", "logging.yaml"))
    if os.path.isabs(relative):
        return relative
    config_dir = getattr(config, "config_dir", None)
    if not config_dir:
        from store_analytics.common.config_loader import default_config_dir
        config_dir = default_config_dir()
    return os.path.join(config_dir, relative)


def _basic_setup(level_name):
    root = logging.getLogger()
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter(DEFAULT_FORMAT, DEFAULT_DATEFMT))
    handler.addFilter(JobContextFilter())
    for existing in list(root.handlers):
        if getattr(existing, "_sa_fallback", False):
            root.removeHandler(existing)
    handler._sa_fallback = True  # pylint: disable=protected-access
    root.addHandler(handler)
    root.setLevel(logging.WARNING)
    logging.getLogger(PACKAGE_LOGGER).setLevel(level_name)


def configure_logging(config=None, level=None, force=False):
    """Configure Python logging for a job process; returns the logging.yaml path or ``"basic"``.

    ``level`` (e.g. from ``--log-level``) wins over ``SA_LOG_LEVEL`` and ``logging.level``
    and is applied to the ``store_analytics`` logger and to root handlers that would
    otherwise filter it.  Repeated calls are cheap no-ops unless ``force`` or a level is given.
    """
    global _configured_with
    with _configure_lock:
        if _configured_with is not None and not force and level is None:
            return _configured_with
        level_name = _normalize_level(level or os.environ.get("SA_LOG_LEVEL")
                                      or _config_value(config, "logging.level", DEFAULT_LEVEL))
        _install_record_factory()
        path = logging_config_path(config)
        used = "basic"
        try:
            with open(path) as handle:
                spec = yaml.safe_load(handle)
            if not isinstance(spec, dict):
                raise ValueError("logging config must be a mapping")
            spec.setdefault("version", 1)
            spec.setdefault("disable_existing_loggers", False)
            logging.config.dictConfig(spec)
            used = path
        except (IOError, OSError, ValueError, TypeError, AttributeError, ImportError, yaml.YAMLError) as exc:
            _basic_setup(level_name)
            LOGGER.warning("Logging config %s unusable (%s); using basic stderr logging", path, exc)

        package_logger = logging.getLogger(PACKAGE_LOGGER)
        package_logger.setLevel(level_name)
        numeric = logging.getLevelName(level_name)
        for handler in logging.getLogger().handlers:
            if handler.level > numeric:
                handler.setLevel(numeric)
        for name, noisy_level in NOISY_LOGGERS.items():
            noisy = logging.getLogger(name)
            if noisy.level == logging.NOTSET:
                noisy.setLevel(noisy_level)
        logging.captureWarnings(True)
        _configured_with = used
        return used


def get_logger(name):
    """``logging.getLogger`` wrapper; bare module names are placed under ``store_analytics``."""
    if not name:
        return logging.getLogger(PACKAGE_LOGGER)
    if name == "__main__" or name.startswith(PACKAGE_LOGGER) or "." in name:
        return logging.getLogger(name)
    return logging.getLogger("{}.{}".format(PACKAGE_LOGGER, name))


def set_spark_log_level(spark, level="WARN"):
    """Set the JVM log level for a SparkSession or SparkContext; returns the level applied."""
    text = str(level or "WARN").strip().upper()
    if text == "WARNING":
        text = "WARN"
    if text not in SPARK_LOG_LEVELS:
        raise ValueError("unknown Spark log level %r" % (level,))
    context = getattr(spark, "sparkContext", spark)
    try:
        context.setLogLevel(text)
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.warning("Could not set Spark log level to %s: %s", text, exc)
        return None
    return text


# ---------------------------------------------------------------------------------------
# Diagnostics
# ---------------------------------------------------------------------------------------
def log_dataframe_stats(logger, df, label, count=False):
    """Log column count (and with ``count=True`` row count and partitions) of a DataFrame.

    Counting triggers a Spark job, so it is off by default; callers that need the number
    anyway (reject counts, recon metrics) pass ``count=True`` and reuse the returned dict.
    """
    stats = {"label": label, "columns": None, "rows": None, "partitions": None}
    try:
        stats["columns"] = len(df.columns)
        if count:
            stats["partitions"] = df.rdd.getNumPartitions()
            stats["rows"] = df.count()
    except Exception as exc:  # pylint: disable=broad-except
        logger.warning("Could not collect statistics for %s: %s", label, exc)
        return stats
    if count:
        logger.info("%s: %s rows, %s columns, %s partitions", label, stats["rows"], stats["columns"],
                    stats["partitions"])
    else:
        logger.info("%s: %s columns", label, stats["columns"])
    if logger.isEnabledFor(logging.DEBUG):
        try:
            logger.debug("%s schema: %s", label, df.schema.simpleString())
        except Exception:  # pylint: disable=broad-except
            logger.debug("%s schema unavailable", label)
    return stats


def format_duration(seconds):
    """``3725.4`` -> ``"1h 02m 05s"``; ``42.17`` -> ``"42.2s"``."""
    if seconds is None:
        return "n/a"
    seconds = float(seconds)
    if seconds < 60:
        return "%.1fs" % seconds
    total = int(round(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return "%dh %02dm %02ds" % (hours, minutes, secs)
    return "%dm %02ds" % (minutes, secs)


def log_banner(logger, title, **fields):
    """Multi-line banner used at job start/finish so runs stand out in long launcher logs."""
    line = "=" * 78
    logger.info(line)
    logger.info(title)
    for key in sorted(fields):
        logger.info("  %-14s %s", key + ":", fields[key])
    logger.info(line)


class Timer(object):
    """Context manager / stopwatch: ``with Timer("load", LOGGER) as t: ...``; ``t.elapsed`` seconds."""

    def __init__(self, label=None, logger=None, level=logging.INFO):
        self.label = label
        self.logger = logger
        self.level = level
        self._start = None
        self._end = None

    def start(self):
        self._start = time.monotonic()
        self._end = None
        return self

    def stop(self):
        if self._start is None:
            raise RuntimeError("Timer.stop() called before start()")
        if self._end is None:
            self._end = time.monotonic()
        return self.elapsed

    @property
    def elapsed(self):
        if self._start is None:
            return 0.0
        end = self._end if self._end is not None else time.monotonic()
        return end - self._start

    @property
    def running(self):
        return self._start is not None and self._end is None

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc_value, tb):
        self.stop()
        if self.logger is not None and self.label:
            outcome = "failed after" if exc_type is not None else "took"
            self.logger.log(self.level, "%s %s %s", self.label, outcome, format_duration(self.elapsed))
        return False
