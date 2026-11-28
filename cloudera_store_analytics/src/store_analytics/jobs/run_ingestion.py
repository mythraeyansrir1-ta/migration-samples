#!/usr/bin/env python
"""
Ingestion runner: landing files and JDBC extracts -> synth_raw (and synth_stage for JDBC).

Called by the shell actions of wf_ingest_daily (one action per feed, through
scripts/run_ingestion.sh) and by wf_clickstream_hourly::

    spark2-submit ... run_ingestion.py --env prod --run-date 2024-01-15 --feed pos_transactions
    spark2-submit ... run_ingestion.py --env prod --run-date 2024-01-15 --feed clickstream --hour 07
    spark2-submit ... run_ingestion.py --env prod --run-date 2024-01-15 --feed daily --parallelism 4

``--feed`` takes feed names, ``all`` (the 12 file feeds), ``daily`` (all but the hourly
clickstream), ``jdbc`` (store master + FX rates) or ``hourly``.  ``crm_customer_full`` is
the full-refresh fallback for the CRM CDC feed and only runs when named.

POS line items depend on the POS headers of the same day (orphan detection, header/line
totals), so ``pos_line_items`` always runs after ``pos_transactions`` and is skipped when
the header ingest failed.  With ``--parallelism > 1`` independent feeds run concurrently
on the same SparkSession (FAIR scheduler pools, one per feed).
"""
import collections
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

from store_analytics.common.constants import FEED_NAMES, STATUS_FAILED
from store_analytics.jobs.step_registry import GroupRunner, skipped_outcome, steps_for, unusable_steps

FILE_FEEDS = tuple(FEED_NAMES)
JDBC_DAILY = ("store_master", "fx_rates")
FEED_GROUPS = collections.OrderedDict([
    ("all", FILE_FEEDS),
    ("daily", tuple(feed for feed in FILE_FEEDS if feed != "clickstream")),
    ("hourly", ("clickstream",)),
    ("jdbc", JDBC_DAILY),
])
# feed -> feeds that must have succeeded first
FEED_DEPENDENCIES = {
    "pos_line_items": ("pos_transactions",),
}
MAX_PARALLELISM = 8


def resolve_feeds(value, available):
    """Expand ``--feed`` (names, groups, ``-feed`` exclusions) in registry order."""
    requested = [item.strip() for item in str(value or "daily").split(",") if item.strip()]
    selected, excluded = [], set()
    for item in requested:
        if item.startswith("-"):
            excluded.add(item[1:])
            continue
        members = FEED_GROUPS.get(item, (item,))
        for feed in members:
            if feed not in available:
                raise ValueError("unknown feed %r (valid: %s, or groups %s)"
                                 % (feed, ", ".join(available), ", ".join(FEED_GROUPS)))
            if feed not in selected:
                selected.append(feed)
    unknown = [feed for feed in excluded if feed not in available]
    if unknown:
        raise ValueError("unknown feed(s) to exclude: %s" % ", ".join(sorted(unknown)))
    ordered = [feed for feed in available if feed in selected and feed not in excluded]
    return ordered


def dependency_waves(feeds):
    """Group feeds into waves where every feed's dependencies sit in an earlier wave."""
    remaining = list(feeds)
    done, waves = set(), []
    while remaining:
        wave = [feed for feed in remaining
                if all(dep in done or dep not in feeds for dep in FEED_DEPENDENCIES.get(feed, ()))]
        if not wave:
            raise ValueError("circular feed dependencies among %s" % ", ".join(remaining))
        waves.append(wave)
        done.update(wave)
        remaining = [feed for feed in remaining if feed not in wave]
    return waves


def _valid_hour(value):
    text = str(value).strip()
    if not text.isdigit() or not 0 <= int(text) <= 23:
        raise ValueError("--hour must be 00-23, got %r" % (value,))
    return "%02d" % int(text)


class IngestionRunner(GroupRunner):
    """Ingest landing files / JDBC extracts for one business date."""

    runner_name = "run_ingestion"
    group = "ingestion"
    description = "Ingest SynthMart landing feeds and JDBC extracts into the raw layer"
    include_heavy_by_default = True

    @classmethod
    def configure_parser(cls, parser):
        parser.add_argument("--hour", dest="hour", default=None,
                            help="clickstream hour (00-23) for the hourly workflow")
        parser.add_argument("--parallelism", dest="parallelism", type=int, default=None,
                            help="feeds ingested concurrently (default ingestion.parallelism or 1)")
        parser.add_argument("--register-partitions", dest="register_partitions", action="store_true",
                            default=False, help="run register_partitions after the feeds as a safety net")
        return parser

    # -- selection ------------------------------------------------------------------------
    def select_steps(self):
        value = getattr(self.args, "feed", None) or getattr(self.args, "step", None) or "daily"
        feeds = resolve_feeds(value, [s for s in steps_for(self.group) if s != "register_partitions"])
        if getattr(self.args, "register_partitions", False) or "register_partitions" in str(value).split(","):
            feeds.append("register_partitions")
        if getattr(self.args, "hour", None) is not None and "clickstream" not in feeds:
            raise ValueError("--hour only applies to the clickstream feed")
        for feed in feeds:
            if feed in FILE_FEEDS and not self.config.get("feeds.%s" % feed):
                self.logger.warning("Feed %s has no entry in feeds.yaml; the job falls back to its defaults", feed)
        return feeds

    def parallelism(self):
        requested = getattr(self.args, "parallelism", None)
        if requested is None:
            requested = self.config.get_int("ingestion.parallelism", 1) or 1
        if requested < 1:
            raise ValueError("--parallelism must be >= 1")
        if requested > MAX_PARALLELISM:
            self.logger.warning("--parallelism %d capped at %d (driver memory)", requested, MAX_PARALLELISM)
        return min(int(requested), MAX_PARALLELISM)

    def step_params(self, step):
        params = {"feed": step}
        if step == "clickstream" and getattr(self.args, "hour", None) is not None:
            params["hour"] = _valid_hour(self.args.hour)
        if step == "fx_rates" and self.config.get_bool("ingestion.fx_backfill_gaps", True):
            params.setdefault("backfill_gaps", "true")
        return params

    def blockers(self, step, outcomes):
        failed = unusable_steps(outcomes)
        for dependency in FEED_DEPENDENCIES.get(step, ()):
            if dependency in failed:
                return "dependency %s failed" % dependency
        return None

    def spark_profile(self, steps):
        # a single-feed action keeps the feed's own profile; multi-feed runs size for the largest feed
        return super(IngestionRunner, self).spark_profile(steps)

    def spark_extra_conf(self, steps):
        if self.parallelism() > 1 and len(steps) > 1:
            return {"spark.scheduler.mode": "FAIR"}
        return None

    # -- execution ------------------------------------------------------------------------
    def execute(self, spark, steps):
        parallelism = self.parallelism()
        if parallelism <= 1 or len(steps) <= 1:
            return super(IngestionRunner, self).execute(spark, steps)
        self.step_runner = self.new_step_runner(spark)
        lock = threading.Lock()
        outcomes = []
        tail = [step for step in steps if step == "register_partitions"]
        feeds = [step for step in steps if step not in tail]
        for index, wave in enumerate(dependency_waves(feeds), 1):
            self.logger.info("Ingestion wave %d: %s (parallelism %d)", index, ", ".join(wave), parallelism)
            pending = []
            for feed in wave:
                reason = self.blockers(feed, outcomes)
                if reason:
                    outcome = skipped_outcome(self.group, feed, reason)
                    self.step_runner.outcomes.append(outcome)
                    outcomes.append(outcome)
                else:
                    pending.append(feed)
            with ThreadPoolExecutor(max_workers=min(parallelism, max(1, len(pending)))) as pool:
                futures = [pool.submit(self._run_in_pool, spark, feed) for feed in pending]
                for future in futures:
                    outcome = future.result()
                    with lock:
                        outcomes.append(outcome)
            if self.fail_fast and any(o.status == STATUS_FAILED for o in outcomes):
                self.logger.error("A feed failed in wave %d; --fail-fast stops the remaining waves", index)
                return outcomes
        for step in tail:
            outcomes.append(self.step_runner.run_step(self.group, step, params=self.step_params(step)))
        return outcomes

    def _run_in_pool(self, spark, feed):
        try:
            spark.sparkContext.setLocalProperty("spark.scheduler.pool", "ingest_%s" % feed)
        except Exception:  # pylint: disable=broad-except
            self.logger.debug("could not set the scheduler pool for %s", feed)
        return self.step_runner.run_step(self.group, feed, params=self.step_params(feed))

    def exit_code(self, outcomes):
        code = super(IngestionRunner, self).exit_code(outcomes)
        loaded = sum(int(o.metrics.get("records_loaded", 0) or 0) for o in outcomes if o.metrics)
        rejected = sum(int(o.metrics.get("records_rejected", 0) or 0) for o in outcomes if o.metrics)
        self.logger.info("Ingestion totals for %s: loaded=%d rejected=%d", self.run_date, loaded, rejected)
        return code


def main(argv=None):
    return IngestionRunner.main(argv)


if __name__ == "__main__":
    sys.exit(main())
