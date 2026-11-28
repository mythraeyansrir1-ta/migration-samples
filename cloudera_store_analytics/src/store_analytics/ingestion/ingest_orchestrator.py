"""
In-process orchestration of a day's ingest jobs on one SparkSession.

Production runs one Oozie shell action per feed (wf_ingest_daily) or
``jobs/run_ingestion.py --feed daily --parallelism 4``.  ``IngestOrchestrator`` is the
library form of the same thing, used by the catch-up notebook
(Jupyter_Notebooks/ops/pipeline_runtime_review), by integration tests and by the DR
procedure in docs/operations_runbook.md where a whole day is replayed from the archive::

    orchestrator = IngestOrchestrator(spark, config, datetime.date(2024, 1, 15))
    summary = orchestrator.run(feeds=["pos_transactions", "pos_line_items", "returns"], parallelism=4)

Feeds run concurrently in a thread pool - Spark's scheduler is thread safe and each thread
gets its own FAIR scheduler pool - except where ``depends_on`` (feeds.yaml) or
:data:`FEED_DEPENDENCIES` orders them: POS line items wait for the POS headers of the same
day and are skipped when the header ingest failed.
"""
import collections
import datetime
import importlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError, describe_exception

LOG = logging.getLogger(__name__)

#: feed / extract -> "module:Class" below store_analytics.ingestion (same as jobs/step_registry)
FEED_JOB_CLASSES = collections.OrderedDict([
    ("pos_transactions", "pos_ingest:PosTransactionsIngestJob"),
    ("pos_line_items", "pos_ingest:PosLineItemsIngestJob"),
    ("ecom_orders", "ecom_orders_ingest:EcomOrdersIngestJob"),
    ("clickstream", "clickstream_ingest:ClickstreamIngestJob"),
    ("customer_master", "customer_cdc_ingest:CustomerCdcIngestJob"),
    ("loyalty_events", "loyalty_events_ingest:LoyaltyEventsIngestJob"),
    ("product_catalog", "product_catalog_ingest:ProductCatalogIngestJob"),
    ("price_history", "merch_supply_ingest:PriceHistoryIngestJob"),
    ("shipments", "merch_supply_ingest:ShipmentsIngestJob"),
    ("returns", "merch_supply_ingest:ReturnsIngestJob"),
    ("inventory_snapshot", "inventory_snapshot_ingest:InventorySnapshotIngestJob"),
    ("promotions", "promotions_ingest:PromotionsIngestJob"),
    ("store_master", "jdbc_extracts:StoreMasterJdbcExtractJob"),
    ("fx_rates", "jdbc_extracts:FxRatesJdbcExtractJob"),
    ("crm_customer_full", "jdbc_extracts:CrmCustomerFullExtractJob"),
    ("register_partitions", "raw_partition_register:RegisterRawPartitionsJob"),
])
FEED_DEPENDENCIES = {"pos_line_items": ("pos_transactions",)}
DEFAULT_DAILY_FEEDS = ("pos_transactions", "pos_line_items", "ecom_orders", "customer_master", "loyalty_events",
                       "product_catalog", "price_history", "inventory_snapshot", "shipments", "promotions", "returns")
MAX_PARALLELISM = 8

FeedOutcome = collections.namedtuple("FeedOutcome", "feed status run_id seconds metrics error")


def load_job_class(feed):
    """Import the job class of ``feed`` lazily (keeps optional deps out of the import path)."""
    target = FEED_JOB_CLASSES.get(feed)
    if target is None:
        raise ConfigError("no ingest job for %r (known: %s)" % (feed, ", ".join(FEED_JOB_CLASSES)), key="feed")
    module_name, class_name = target.split(":")
    module = importlib.import_module("store_analytics.ingestion.%s" % module_name)
    return getattr(module, class_name)


def dependency_order(feeds, dependencies):
    """Waves of feeds whose dependencies (inside ``feeds``) sit in earlier waves."""
    remaining = list(feeds)
    done, waves = set(), []
    while remaining:
        wave = [f for f in remaining if all(d in done or d not in feeds for d in dependencies.get(f, ()))]
        if not wave:
            raise ConfigError("circular ingest dependencies among %s" % ", ".join(remaining), key="depends_on")
        waves.append(wave)
        done.update(wave)
        remaining = [f for f in remaining if f not in wave]
    return waves


class IngestRunSummary(object):
    """Outcomes of one orchestrated run plus the roll-ups the runner logs."""

    def __init__(self, run_date):
        self.run_date = run_date
        self.outcomes = collections.OrderedDict()
        self.started = time.time()
        self.finished = None
        self._lock = threading.Lock()

    def add(self, outcome):
        with self._lock:
            self.outcomes[outcome.feed] = outcome

    def by_status(self, status):
        return [o.feed for o in self.outcomes.values() if o.status == status]

    @property
    def failed(self):
        return self.by_status(STATUS_FAILED)

    @property
    def ok(self):
        return not self.failed

    @property
    def status(self):
        if self.failed:
            return STATUS_FAILED if not (self.by_status(STATUS_SUCCESS) or self.by_status(STATUS_PARTIAL)) \
                else STATUS_PARTIAL
        if self.by_status(STATUS_PARTIAL):
            return STATUS_PARTIAL
        if self.outcomes and all(o.status == STATUS_SKIPPED for o in self.outcomes.values()):
            return STATUS_SKIPPED
        return STATUS_SUCCESS

    def total(self, metric):
        return sum(int((o.metrics or {}).get(metric) or 0) for o in self.outcomes.values())

    def to_dict(self):
        return collections.OrderedDict([
            ("run_date", str(self.run_date)),
            ("status", self.status),
            ("seconds", round((self.finished or time.time()) - self.started, 1)),
            ("records_loaded", self.total("records_loaded")),
            ("records_rejected", self.total("records_rejected")),
            ("feeds", collections.OrderedDict(
                (o.feed, {"status": o.status, "seconds": o.seconds, "error": o.error,
                          "records_loaded": (o.metrics or {}).get("records_loaded")})
                for o in self.outcomes.values())),
        ])

    def format_table(self):
        lines = ["%-20s %-8s %8s %10s %9s  %s" % ("feed", "status", "seconds", "loaded", "rejected", "error")]
        for outcome in self.outcomes.values():
            metrics = outcome.metrics or {}
            lines.append("%-20s %-8s %8.1f %10s %9s  %s" % (
                outcome.feed, outcome.status, outcome.seconds or 0.0, metrics.get("records_loaded", "-"),
                metrics.get("records_rejected", "-"), (outcome.error or "")[:80]))
        return "\n".join(lines)


class IngestOrchestrator(object):
    """Runs ingest jobs for one business date; see the module docstring."""

    def __init__(self, spark, config, run_date, dry_run=False, params=None, job_loader=None):
        self.spark = spark
        self.config = config
        self.run_date = run_date if isinstance(run_date, datetime.date) else \
            datetime.datetime.strptime(str(run_date), "%Y-%m-%d").date()
        self.dry_run = dry_run
        self.params = dict(params or {})
        self.job_loader = job_loader or load_job_class
        self.fail_fast = bool(config.get("ingestion.orchestrator.fail_fast", False)) if config is not None else False

    def default_feeds(self):
        configured = self.config.get("ingestion.orchestrator.daily_feeds") if self.config is not None else None
        return list(configured or DEFAULT_DAILY_FEEDS)

    def dependencies(self, feeds):
        deps = dict(FEED_DEPENDENCIES)
        for feed in feeds:
            declared = self.config.get("feeds.%s.depends_on" % feed) if self.config is not None else None
            if declared:
                deps[feed] = tuple(declared)
        return deps

    def params_for(self, feed):
        params = dict(self.params.get("*", {}))
        params.update(self.params.get(feed, {}))
        return params

    def _set_pool(self, feed):
        pool = "%s_%s" % (self.config.get("ingestion.orchestrator.scheduler_pool", "ingest") if self.config else
                          "ingest", feed)
        try:
            self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", pool)
        except Exception:  # pylint: disable=broad-except
            LOG.debug("scheduler pool not set for %s", feed)

    def run_feed(self, feed):
        started = time.time()
        self._set_pool(feed)
        try:
            job_class = self.job_loader(feed)
            job = job_class(self.spark, self.config, self.run_date, dry_run=self.dry_run, params=self.params_for(feed))
            result = job.run()
        except Exception as exc:  # pylint: disable=broad-except
            LOG.exception("Ingest of %s could not be started", feed)
            return FeedOutcome(feed, STATUS_FAILED, None, round(time.time() - started, 1), {},
                               describe_exception(exc))
        return FeedOutcome(feed, result.status, result.run_id, round(time.time() - started, 1),
                           dict(result.metrics or {}), result.error)

    def run(self, feeds=None, parallelism=4):
        """Run ``feeds`` (default: the configured daily feeds) and return an :class:`IngestRunSummary`."""
        feeds = list(feeds or self.default_feeds())
        unknown = [f for f in feeds if f not in FEED_JOB_CLASSES]
        if unknown:
            raise ConfigError("unknown feed(s): %s" % ", ".join(unknown), key="feeds")
        parallelism = max(1, min(int(parallelism or 1), MAX_PARALLELISM))
        deps = self.dependencies(feeds)
        summary = IngestRunSummary(self.run_date)
        LOG.info("Ingesting %d feed(s) for %s with parallelism %d", len(feeds), self.run_date, parallelism)
        for index, wave in enumerate(dependency_order(feeds, deps), 1):
            runnable = []
            for feed in wave:
                blocked = [d for d in deps.get(feed, ()) if d in summary.outcomes and
                           summary.outcomes[d].status == STATUS_FAILED]
                if blocked:
                    summary.add(FeedOutcome(feed, STATUS_SKIPPED, None, 0.0, {},
                                            "dependency %s failed" % ", ".join(blocked)))
                else:
                    runnable.append(feed)
            LOG.info("Wave %d: %s", index, ", ".join(runnable) or "-")
            if parallelism == 1 or len(runnable) <= 1:
                for feed in runnable:
                    summary.add(self.run_feed(feed))
            else:
                with ThreadPoolExecutor(max_workers=min(parallelism, len(runnable))) as pool:
                    futures = dict((pool.submit(self.run_feed, feed), feed) for feed in runnable)
                    for future in as_completed(futures):
                        summary.add(future.result())
            if self.fail_fast and summary.failed:
                LOG.error("fail_fast: stopping after wave %d (%s failed)", index, ", ".join(summary.failed))
                break
        summary.finished = time.time()
        LOG.info("Ingest summary for %s:\n%s", self.run_date, summary.format_table())
        return summary
