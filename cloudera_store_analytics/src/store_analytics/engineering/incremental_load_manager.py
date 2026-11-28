"""
Watermarks and load windows for the incremental jobs.

A watermark is the last *ingest date* a job has fully processed.  It lives on HDFS next to
the control files, one JSON document per job::

    /data/synthmart/control/watermarks/build_fact_sales.json
    {
      "job_name": "build_fact_sales",
      "watermark": "2024-01-14",
      "updated_ts": "2024-01-15 03:41:07",
      "run_id": "build_fact_sales_20240114_...",
      "env": "prod",
      "history": [{"watermark": "2024-01-13", "updated_ts": "...", "run_id": "..."}, ...]
    }

Jobs written before RDE-1122 (2020) stored a bare ``2020-06-30`` line in a ``.txt`` file
under the same directory; :meth:`IncrementalLoadManager.get_watermark` still reads those
so a re-deployed old job keeps its position.

The next load window is ``(watermark + 1 - lookback_days, run_date)``.  Two guard rails:

* a watermark never moves backwards unless ``force=True`` (a re-run of an old business date
  must not make the next daily run re-read two weeks of clickstream);
* a window longer than ``max_days`` is clipped.  By default the *newest* ``max_days`` are
  kept (``catch_up="latest"``: the daily SLA matters more, older dates are replayed with
  run_heavy_backfill.py); ``catch_up="oldest"`` processes the backlog in order instead.
"""
import collections
import json
import logging
import posixpath

from store_analytics.common.date_utils import add_days, date_range, format_date, parse_date, utc_now
from store_analytics.common.exceptions import ConfigError, HdfsCommandError, StoreAnalyticsError

LOG = logging.getLogger(__name__)

WATERMARK_VERSION = 2
HISTORY_LENGTH = 30
DEFAULT_INITIAL_LOOKBACK_DAYS = 0
DEFAULT_MAX_DAYS = 31
CATCH_UP_MODES = ("latest", "oldest")
LEGACY_SUFFIX = ".txt"


class WatermarkError(StoreAnalyticsError):
    """A watermark file exists but cannot be used (corrupt JSON, moving backwards, ...)."""


class LoadWindow(collections.namedtuple("LoadWindow", "start_date end_date")):
    """Inclusive date window; ``start_date > end_date`` means there is nothing to load."""

    __slots__ = ()

    @property
    def is_empty(self):
        return self.start_date > self.end_date

    @property
    def days(self):
        return 0 if self.is_empty else (self.end_date - self.start_date).days + 1

    def dates(self):
        return [] if self.is_empty else date_range(self.start_date, self.end_date)

    def partition_values(self):
        """``["2024-01-14", "2024-01-15"]`` - the ingest_dt partitions of the window."""
        return [format_date(d) for d in self.dates()]

    def partition_filter(self, column):
        """SQL predicate for ``read_table``; an empty window yields an always-false predicate."""
        if self.is_empty:
            return "1 = 0"
        return "{} BETWEEN '{}' AND '{}'".format(column, format_date(self.start_date), format_date(self.end_date))

    def __str__(self):
        if self.is_empty:
            return "<empty window after %s>" % format_date(self.end_date)
        return "%s..%s" % (format_date(self.start_date), format_date(self.end_date))


def _default_client(config, dry_run=False):
    from store_analytics.common.hdfs_utils import HdfsClient
    return HdfsClient(config, dry_run=dry_run)


def _default_paths(config):
    from store_analytics.common.path_registry import HdfsPaths
    return HdfsPaths(config)


class IncrementalLoadManager(object):
    """Read/write job watermarks and derive load windows (see module docstring).

    :param config: JobConfig; ``incremental.*`` keys tune the defaults
        (``initial_lookback_days``, ``max_days``, ``catch_up``, ``history_length``).
    :param hdfs_client: object with ``exists``/``cat``/``write_text``/``mkdir`` (an
        ``HdfsClient``); built from ``config`` when omitted.
    """

    def __init__(self, config, hdfs_client=None, dry_run=False, paths=None):
        self.config = config
        self.dry_run = bool(dry_run)
        self.client = hdfs_client if hdfs_client is not None else _default_client(config, dry_run=self.dry_run)
        self.paths = paths if paths is not None else _default_paths(config)
        self.history_length = int(self._setting("history_length", HISTORY_LENGTH))
        self._cache = {}

    def _setting(self, name, default=None):
        if self.config is None:
            return default
        value = self.config.get("incremental.%s" % name, None) if hasattr(self.config, "get") else None
        return default if value is None else value

    # -- locations ---------------------------------------------------------------------
    def watermark_path(self, job_name):
        return self.paths.watermark_file(job_name)

    def legacy_watermark_path(self, job_name):
        path = self.watermark_path(job_name)
        return posixpath.splitext(path)[0] + LEGACY_SUFFIX

    # -- reading -----------------------------------------------------------------------
    def read_document(self, job_name):
        """The watermark document of ``job_name`` as a dict (``None`` when there is none)."""
        if job_name in self._cache:
            return self._cache[job_name]
        path = self.watermark_path(job_name)
        document = None
        if self.client.exists(path):
            text = self.client.cat(path)
            try:
                document = json.loads(text)
            except ValueError as exc:
                raise WatermarkError("watermark file %s is not valid JSON (%s); fix or remove it, then re-run"
                                     % (path, exc), job_name=job_name, path=path)
            if not isinstance(document, dict) or "watermark" not in document:
                raise WatermarkError("watermark file %s has no 'watermark' entry" % path, job_name=job_name)
        else:
            legacy = self.legacy_watermark_path(job_name)
            if self.client.exists(legacy):
                text = (self.client.cat(legacy) or "").strip().splitlines()
                value = text[0].strip() if text else ""
                if value:
                    LOG.warning("Using legacy watermark %s for %s (%s); it is migrated on the next update",
                                legacy, job_name, value)
                    document = {"job_name": job_name, "watermark": value, "legacy_path": legacy, "history": []}
        self._cache[job_name] = document
        return document

    def get_watermark(self, job_name):
        """Last fully processed ingest date of ``job_name`` (``datetime.date``) or ``None``."""
        document = self.read_document(job_name)
        if not document or not document.get("watermark"):
            return None
        try:
            return parse_date(document["watermark"])
        except ValueError as exc:
            raise WatermarkError("watermark of %s is not a date: %r (%s)" % (job_name, document["watermark"], exc),
                                 job_name=job_name)

    def watermark_history(self, job_name):
        """Previous watermarks, newest first (``[{"watermark", "updated_ts", "run_id"}]``)."""
        document = self.read_document(job_name) or {}
        return list(document.get("history") or [])

    # -- writing -----------------------------------------------------------------------
    def set_watermark(self, job_name, value, run_id=None, force=False):
        """Advance the watermark of ``job_name`` to ``value``; returns the stored date.

        Refuses to move backwards unless ``force`` (use :meth:`reset_watermark` for the
        deliberate case).  Setting the current value again is a no-op apart from the log line.
        """
        new_value = parse_date(value)
        previous_doc = self.read_document(job_name) or {}
        previous = self.get_watermark(job_name)
        if previous is not None and new_value < previous and not force:
            raise WatermarkError("refusing to move the watermark of %s back from %s to %s (use force/reset)"
                                 % (job_name, format_date(previous), format_date(new_value)), job_name=job_name)
        if previous is not None and new_value == previous and not force:
            LOG.info("Watermark of %s unchanged at %s", job_name, format_date(new_value))
            return new_value

        history = list(previous_doc.get("history") or [])
        if previous is not None:
            history.insert(0, {
                "watermark": format_date(previous),
                "updated_ts": previous_doc.get("updated_ts"),
                "run_id": previous_doc.get("run_id"),
            })
        document = collections.OrderedDict([
            ("job_name", job_name),
            ("watermark", format_date(new_value)),
            ("updated_ts", format_date(utc_now(), "%Y-%m-%d %H:%M:%S")),
            ("run_id", run_id),
            ("env", getattr(self.config, "env", None)),
            ("version", WATERMARK_VERSION),
            ("history", history[: self.history_length]),
        ])
        path = self.watermark_path(job_name)
        if self.dry_run:
            LOG.info("[dry-run] would set watermark of %s to %s (%s)", job_name, document["watermark"], path)
            return new_value
        self.client.mkdir(posixpath.dirname(path))
        try:
            self.client.write_text(path, json.dumps(document, indent=2) + "\n")
        except HdfsCommandError as exc:
            raise WatermarkError("could not write watermark %s: %s" % (path, exc), job_name=job_name, path=path)
        self._cache[job_name] = dict(document)
        LOG.info("Watermark of %s moved %s -> %s", job_name, format_date(previous) if previous else "none",
                 document["watermark"])
        return new_value

    def reset_watermark(self, job_name, value, run_id=None, reason=None):
        """Set the watermark to an older (or any) date on purpose, e.g. before a replay."""
        LOG.warning("Resetting watermark of %s to %s%s", job_name, format_date(parse_date(value)),
                    " (%s)" % reason if reason else "")
        return self.set_watermark(job_name, value, run_id=run_id, force=True)

    def clear_watermark(self, job_name):
        """Remove the watermark: the next run starts like a first load."""
        path = self.watermark_path(job_name)
        self._cache.pop(job_name, None)
        if self.dry_run:
            LOG.info("[dry-run] would remove %s", path)
            return False
        if not self.client.exists(path):
            return False
        self.client.rm(path, skip_trash=False, missing_ok=True)
        return True

    # -- windows -----------------------------------------------------------------------
    def compute_load_window(self, job_name, run_date, lookback_days=0, max_days=DEFAULT_MAX_DAYS, catch_up=None,
                            override_start=None):
        """Ingest dates the next run of ``job_name`` has to process, as a :class:`LoadWindow`.

        * with a watermark: ``watermark + 1 - lookback_days .. run_date``;
        * without one (first run): ``run_date - incremental.initial_lookback_days .. run_date``;
        * ``override_start`` (``--param watermark_override=``) replaces the computed start;
        * windows longer than ``max_days`` are clipped according to ``catch_up``.
        """
        end = parse_date(run_date)
        lookback = max(int(lookback_days or 0), 0)
        mode = catch_up or self._setting("catch_up", "latest")
        if mode not in CATCH_UP_MODES:
            raise ConfigError("incremental.catch_up must be one of %s, got %r" % (CATCH_UP_MODES, mode),
                              key="incremental.catch_up")
        if override_start is not None:
            start = parse_date(override_start)
            LOG.warning("Load window of %s starts at the override %s", job_name, format_date(start))
        else:
            watermark = self.get_watermark(job_name)
            if watermark is None:
                initial = int(self._setting("initial_lookback_days", DEFAULT_INITIAL_LOOKBACK_DAYS))
                start = add_days(end, -max(initial, lookback))
                LOG.info("No watermark for %s: first load from %s", job_name, format_date(start))
            else:
                start = add_days(watermark, 1 - lookback)
                if watermark >= end and lookback == 0:
                    LOG.info("%s is up to date (watermark %s, run date %s)", job_name, format_date(watermark),
                             format_date(end))
                    return LoadWindow(add_days(end, 1), end)

        if max_days and start <= end:
            limit = int(max_days)
            if (end - start).days + 1 > limit:
                if mode == "latest":
                    clipped = add_days(end, -(limit - 1))
                    LOG.warning("Load window of %s clipped to the newest %d day(s): %s..%s (dates %s..%s need a "
                                "backfill run)", job_name, limit, format_date(clipped), format_date(end),
                                format_date(start), format_date(add_days(clipped, -1)))
                    start = clipped
                else:
                    clipped_end = add_days(start, limit - 1)
                    LOG.warning("Load window of %s clipped to the oldest %d day(s): %s..%s; %d day(s) remain",
                                job_name, limit, format_date(start), format_date(clipped_end),
                                (end - clipped_end).days)
                    end = clipped_end
        window = LoadWindow(start, end)
        LOG.info("Load window of %s: %s", job_name, window)
        return window

    def pending_dates(self, job_name, run_date, max_days=DEFAULT_MAX_DAYS):
        """Dates between the watermark and ``run_date`` (no clipping beyond ``max_days``)."""
        return self.compute_load_window(job_name, run_date, max_days=max_days).dates()

    def lag_days(self, job_name, run_date):
        """Days between the watermark and ``run_date`` (``None`` without watermark)."""
        watermark = self.get_watermark(job_name)
        if watermark is None:
            return None
        return (parse_date(run_date) - watermark).days

    def commit_window(self, job_name, window, run_id=None):
        """Advance the watermark to the end of a processed window (no-op for empty windows)."""
        if window is None or window.is_empty:
            LOG.info("Nothing to commit for %s", job_name)
            return self.get_watermark(job_name)
        return self.set_watermark(job_name, window.end_date, run_id=run_id)

    def status(self, job_names, run_date):
        """``[{"job_name", "watermark", "lag_days"}]`` for the ops dashboard / audit report."""
        rows = []
        for name in job_names:
            try:
                watermark = self.get_watermark(name)
            except WatermarkError as exc:
                rows.append({"job_name": name, "watermark": None, "lag_days": None, "error": str(exc)})
                continue
            rows.append({
                "job_name": name,
                "watermark": format_date(watermark) if watermark else None,
                "lag_days": (parse_date(run_date) - watermark).days if watermark else None,
            })
        return rows
