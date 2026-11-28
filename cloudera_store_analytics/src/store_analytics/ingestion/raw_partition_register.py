"""
Safety net for the raw layer: register partition directories the metastore does not know.

The ingest jobs register their partition themselves, but directories still appear without
a metastore entry - a job killed between the HDFS move and ``ALTER TABLE ... ADD PARTITION``,
files replayed by hand with ``hdfs dfs -mv`` during an incident, or the CRM full extract
run from the edge node.  ``MSCK REPAIR TABLE`` over a raw table with 400 days x 24 hours of
clickstream partitions takes over an hour on Hive 2.1, so this job only looks at the last
``lookback_days`` of directories and adds exactly the missing ones.

``RegisterRawPartitionsJob`` runs at the end of wf_ingest_daily (after the hive2 MSCK
action that still exists for the legacy tables) and on demand::

    run_ingestion.py --feed register_partitions --param feeds=clickstream --param lookback_days=10
"""
import collections
import datetime
import logging
import posixpath
import re

from store_analytics.common import hive_utils
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion.feed_registry import load_feed_specs

LOG = logging.getLogger(__name__)

_PARTITION_DIR_RE = re.compile(r"^(?P<col>[a-z_]+)=(?P<value>[^/]+)$")
DEFAULT_LOOKBACK_DAYS = 3
MSCK_FALLBACK_THRESHOLD = 500


def parse_partition_dir(name):
    """``ingest_dt=2024-01-15`` -> ``("ingest_dt", "2024-01-15")`` (``None`` for other names)."""
    match = _PARTITION_DIR_RE.match(str(name).rstrip("/").rsplit("/", 1)[-1])
    if not match:
        return None
    return match.group("col"), match.group("value")


def spec_key(spec):
    """Hashable key of a partition spec dict (column order preserved)."""
    return tuple((str(k), str(v)) for k, v in spec.items())


def dates_back(run_date, days):
    return [(run_date - datetime.timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(days)]


class RawPartitionRegistrar(object):
    """Compares raw partition directories with the metastore and registers the difference."""

    def __init__(self, spark, config, hdfs_client=None, paths=None, dry_run=False):
        self.spark = spark
        self.config = config
        self.dry_run = dry_run
        self.hdfs = hdfs_client or HdfsClient(config, dry_run=dry_run)
        if paths is None:
            from store_analytics.common.path_registry import HdfsPaths
            paths = HdfsPaths(config)
        self.paths = paths
        self.specs = load_feed_specs(config)

    # -- discovery -------------------------------------------------------------------------
    def _subdirs(self, path):
        return [e.path for e in self.hdfs.ls_entries(path) if e.is_dir]

    def _has_files(self, path):
        return any(not e.is_dir and not posixpath.basename(e.path).startswith(("_", "."))
                   for e in self.hdfs.ls_entries(path))

    def discover(self, feed, dates):
        """Partition specs (OrderedDicts) with data files below the feed's raw directory for ``dates``."""
        spec = self.specs[feed]
        found = []
        for value in dates:
            day_dir = self.paths.raw_partition_dir(feed, value, partition_col=spec.partition_column)
            if not self.hdfs.is_dir(day_dir):
                continue
            if spec.is_hourly:
                for hour_dir in self._subdirs(day_dir):
                    parsed = parse_partition_dir(hour_dir)
                    if parsed is None or parsed[0] != "ingest_hour" or not self._has_files(hour_dir):
                        continue
                    found.append((collections.OrderedDict([(spec.partition_column, value), ("ingest_hour", parsed[1])]),
                                  hour_dir))
            elif self._has_files(day_dir):
                found.append((collections.OrderedDict([(spec.partition_column, value)]), day_dir))
        return found

    def registered(self, feed):
        """Specs registered in the metastore for the feed's raw table (as keys)."""
        table = self.specs[feed].raw_table
        try:
            partitions = hive_utils.list_table_partitions(self.spark, table)
        except Exception as exc:  # pylint: disable=broad-except
            LOG.warning("Cannot list partitions of %s: %s", table, exc)
            return None
        return set(spec_key(p) for p in partitions)

    def missing(self, feed, dates):
        known = self.registered(feed)
        candidates = self.discover(feed, dates)
        if known is None:
            return candidates
        return [(spec, path) for spec, path in candidates if spec_key(spec) not in known]

    # -- registration ----------------------------------------------------------------------
    def register(self, feed, missing):
        table = self.specs[feed].raw_table
        added, failed = [], []
        for spec, path in missing:
            if self.dry_run:
                LOG.info("[dry-run] would register %s %s", table, dict(spec))
                added.append(spec)
                continue
            try:
                hive_utils.add_partition(self.spark, table, spec, location=self.paths.qualify(path))
                added.append(spec)
            except Exception as exc:  # pylint: disable=broad-except
                LOG.error("Could not register %s %s: %s", table, dict(spec), exc)
                failed.append((spec, str(exc)))
        return added, failed

    def repair(self, feed):
        """Full MSCK for a feed (used when far too many partitions are missing)."""
        table = self.specs[feed].raw_table
        if self.dry_run:
            LOG.info("[dry-run] would run MSCK REPAIR TABLE %s", table)
            return None
        return hive_utils.msck_repair(self.spark, table)

    def run(self, feeds, dates):
        summary = collections.OrderedDict()
        for feed in feeds:
            missing = self.missing(feed, dates)
            if len(missing) > MSCK_FALLBACK_THRESHOLD:
                LOG.warning("%d partitions of %s missing; falling back to MSCK REPAIR", len(missing), feed)
                self.repair(feed)
                summary[feed] = {"missing": len(missing), "added": len(missing), "failed": 0, "msck": True}
                continue
            added, failed = self.register(feed, missing)
            summary[feed] = {"missing": len(missing), "added": len(added), "failed": len(failed), "msck": False}
            if added:
                LOG.info("Registered %d partition(s) of %s: %s", len(added), feed,
                         ", ".join("/".join("%s=%s" % kv for kv in s.items()) for s in added[:10]))
        return summary


class RegisterRawPartitionsJob(SparkJob):
    """Register raw partition directories missing from the Hive metastore."""

    job_name = "register_raw_partitions"
    pipeline = "maintenance"
    input_tables = ()
    output_tables = (Tables.RAW_POS_TRANSACTIONS, Tables.RAW_POS_LINE_ITEMS, Tables.RAW_ECOM_ORDERS,
                     Tables.RAW_CLICKSTREAM_EVENTS, Tables.RAW_CUSTOMER_MASTER, Tables.RAW_LOYALTY_EVENTS,
                     Tables.RAW_PRODUCT_CATALOG, Tables.RAW_PRICE_HISTORY, Tables.RAW_INVENTORY_SNAPSHOT,
                     Tables.RAW_SHIPMENTS, Tables.RAW_PROMOTIONS, Tables.RAW_RETURNS)
    input_sources = ("hdfs:/data/synthmart/raw",)
    output_paths = ()
    spark_profile = "small"

    def execute(self):
        registrar = RawPartitionRegistrar(self.spark, self.config, paths=self.paths, dry_run=self.dry_run)
        requested = self.param("feeds", None, cast=list)
        feeds = [f for f in registrar.specs if not requested or f in requested]
        unknown = sorted(set(requested or ()) - set(registrar.specs))
        if unknown:
            from store_analytics.common.exceptions import ConfigError
            raise ConfigError("unknown feed(s) for register_partitions: %s" % ", ".join(unknown), key="feeds")
        lookback = int(self.param("lookback_days", self.config.get(
            "ingestion.raw_partition_register.lookback_days", DEFAULT_LOOKBACK_DAYS), cast=int))
        summary = registrar.run(feeds, dates_back(self.run_date, lookback))
        metrics = collections.OrderedDict([
            ("feeds_checked", len(feeds)),
            ("lookback_days", lookback),
            ("partitions_missing", sum(s["missing"] for s in summary.values())),
            ("partitions_added", sum(s["added"] for s in summary.values())),
            ("partitions_failed", sum(s["failed"] for s in summary.values())),
        ])
        for feed, stats in summary.items():
            if stats["missing"]:
                metrics["added.%s" % feed] = stats["added"]
        if metrics["partitions_failed"]:
            metrics["status"] = "PARTIAL"
            metrics["partial_reason"] = "%d partition(s) could not be registered" % metrics["partitions_failed"]
        return metrics
