"""Graphite (Carbon plaintext protocol) publisher for job metrics.

Every job publishes its duration, status and numeric metrics (row counts, rejects,
partitions written) to ``graphite.synthmart.example:2003``; the "Retail Data Platform"
Grafana dashboards and the runtime-trend alerts read them from there.  Metric paths are
``<metrics.prefix>.<env>.<name>``, e.g.
``synthmart.store_analytics.prod.jobs.build_fact_sales.duration_seconds``.

Publishing is strictly best effort: a Graphite outage must never fail a job, so network
errors are logged and swallowed.  Metrics are buffered and sent in one TCP connection
by :meth:`MetricsPublisher.flush`.
"""
import calendar
import datetime
import logging
import math
import re
import socket
import time
from collections import OrderedDict
from decimal import Decimal

from store_analytics.common.constants import STATUS_SUCCESS

LOG = logging.getLogger(__name__)

DEFAULT_HOST = "graphite.synthmart.example"
DEFAULT_PORT = 2003
DEFAULT_PREFIX = "synthmart.store_analytics"
DEFAULT_TIMEOUT_SECONDS = 5.0
MAX_LINES_PER_SEND = 1000

_INVALID_COMPONENT_CHARS = re.compile(r"[^A-Za-z0-9_\-]+")


def _metrics_setting(config, name, default=None):
    section = config.get("metrics") if config is not None else None
    value = section.get(name) if section else None
    return default if value is None else value


def sanitize_metric_name(name):
    """Graphite-safe dotted path: each component reduced to ``[A-Za-z0-9_-]``."""
    components = []
    for part in str(name).split("."):
        cleaned = _INVALID_COMPONENT_CHARS.sub("_", part.strip()).strip("_")
        if cleaned:
            components.append(cleaned)
    if not components:
        raise ValueError("empty metric name: %r" % (name,))
    return ".".join(components)


def _epoch(ts):
    if ts is None:
        return int(time.time())
    if isinstance(ts, datetime.datetime):
        if ts.tzinfo is not None:
            return int(calendar.timegm(ts.utctimetuple()))
        return int(calendar.timegm(ts.timetuple()))  # naive timestamps are UTC on the cluster
    if isinstance(ts, datetime.date):
        return int(calendar.timegm(ts.timetuple()))
    return int(ts)


def is_numeric_metric(value):
    """True for values Graphite can store (numbers and booleans, not NaN/inf)."""
    if isinstance(value, bool):
        return True
    if isinstance(value, (int, Decimal)):
        return True
    if isinstance(value, float):
        return not (math.isnan(value) or math.isinf(value))
    return False


def _render_value(value):
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise ValueError("metric value must be finite, got %r" % value)
        if value.is_integer():
            return str(int(value))
        return ("%.6f" % value).rstrip("0").rstrip(".")
    return str(int(value))


def format_line(name, value, ts):
    """One Carbon plaintext line: ``<path> <value> <epoch seconds>\\n``."""
    return "%s %s %d\n" % (sanitize_metric_name(name), _render_value(value), _epoch(ts))


class MetricsPublisher(object):
    """Buffers gauges, counters and timings and sends them to Graphite on :meth:`flush`."""

    def __init__(self, config=None, dry_run=False):
        self.enabled = bool(_metrics_setting(config, "enabled", False))
        self.host = _metrics_setting(config, "graphite_host", DEFAULT_HOST)
        self.port = int(_metrics_setting(config, "graphite_port", DEFAULT_PORT))
        self.timeout = float(_metrics_setting(config, "timeout_seconds", DEFAULT_TIMEOUT_SECONDS))
        env = getattr(config, "env", None) if config is not None else None
        prefix = _metrics_setting(config, "prefix", DEFAULT_PREFIX)
        self.prefix = sanitize_metric_name("%s.%s" % (prefix, env) if env else prefix)
        self.dry_run = bool(dry_run)
        self._lines = []
        self._counters = OrderedDict()

    def _path(self, name):
        return "%s.%s" % (self.prefix, sanitize_metric_name(name))

    def gauge(self, name, value, ts=None):
        """Record the current value of ``name``."""
        if not is_numeric_metric(value):
            LOG.debug("Skipping non-numeric metric %s=%r", name, value)
            return
        self._lines.append(format_line(self._path(name), value, ts))

    def counter(self, name, value=1):
        """Add ``value`` to a counter; counters are summed until the next flush."""
        if not is_numeric_metric(value):
            raise ValueError("counter increment must be numeric, got %r" % (value,))
        path = self._path(name)
        self._counters[path] = self._counters.get(path, 0) + value

    def timing(self, name, seconds):
        """Record a duration in seconds under ``<name>.seconds``."""
        self.gauge("%s.seconds" % name, float(seconds))

    def pending(self):
        """Lines that the next :meth:`flush` would send."""
        now = int(time.time())
        return list(self._lines) + [format_line(path, value, now) for path, value in self._counters.items()]

    def _send(self, lines):
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        try:
            for start in range(0, len(lines), MAX_LINES_PER_SEND):
                sock.sendall("".join(lines[start:start + MAX_LINES_PER_SEND]).encode("utf-8"))
        finally:
            sock.close()

    def flush(self):
        """Send buffered metrics; returns the number of lines sent (0 when disabled/failed)."""
        lines = self.pending()
        self._lines = []
        self._counters = OrderedDict()
        if not lines:
            return 0
        if not self.enabled:
            LOG.debug("Metrics disabled; dropped %d line(s)", len(lines))
            return 0
        if self.dry_run:
            for line in lines:
                LOG.info("[dry-run] metric %s", line.strip())
            return len(lines)
        try:
            self._send(lines)
        except (socket.error, OSError) as exc:
            LOG.warning("Could not publish %d metric(s) to %s:%s: %s", len(lines), self.host, self.port, exc)
            return 0
        LOG.debug("Published %d metric(s) to %s:%s", len(lines), self.host, self.port)
        return len(lines)


def _field(job_result, name):
    if isinstance(job_result, dict):
        return job_result.get(name)
    return getattr(job_result, name, None)


def publish_job_result(job_result, config=None):
    """Publish duration, status and numeric metrics of a ``JobResult``; never raises.

    Returns the number of lines sent.
    """
    try:
        publisher = MetricsPublisher(config)
        if not publisher.enabled:
            return 0
        job_name = sanitize_metric_name(_field(job_result, "job_name") or "unknown_job")
        status = str(_field(job_result, "status") or "UNKNOWN")
        start_ts = _field(job_result, "start_ts")
        end_ts = _field(job_result, "end_ts")
        ts = end_ts or start_ts
        base = "jobs.%s" % job_name
        if isinstance(start_ts, datetime.datetime) and isinstance(end_ts, datetime.datetime):
            publisher.gauge(base + ".duration_seconds", (end_ts - start_ts).total_seconds(), ts)
        publisher.gauge(base + ".status." + status.lower(), 1, ts)
        publisher.gauge(base + ".success", status == STATUS_SUCCESS, ts)
        for key, value in sorted((_field(job_result, "metrics") or {}).items()):
            if key == "status" or not is_numeric_metric(value):
                continue
            publisher.gauge("%s.metrics.%s" % (base, key), value, ts)
        return publisher.flush()
    except Exception as exc:  # metrics must never break a job
        LOG.warning("Publishing job metrics failed: %s", exc)
        return 0
