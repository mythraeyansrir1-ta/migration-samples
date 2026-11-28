"""
Loyalty ledger build: ``synth_core.fact_loyalty_ledger`` (partition ``event_dt``).

Step ``core.fact_loyalty_ledger`` of the customer_360 pipeline.  Every SynthRewards points
movement (EARN, REDEEM, EXPIRE, ADJUST, TIER_CHANGE) staged from the loyalty platform's Avro
feed becomes one ledger row with the member's running points balance after the event.

Running balance
---------------
``running_points_balance`` = balance before the first built day (``prior_balances``) plus
the cumulative points of the member's events ordered by ``event_ts``, ``event_id``
(``compute_running_balance``).  Because the balance of every later event depends on every
earlier one, a late event for day D-3 means D-3 .. D are all rebuilt - the job always
writes a contiguous range of days ending at the run date.

The prior balance is the balance of the member's last ledger row before the range.  Only
``balance_lookback_days`` (730) of ledger partitions are scanned: points expire after 24
months without activity (an EXPIRE event zeroes the balance), so an older last row means a
zero balance anyway.

Validation
----------
* sign rules per event type (EARN >= 0, REDEEM/EXPIRE <= 0, TIER_CHANGE = 0)
* negative running balances (the platform must never let a member redeem more than the
  balance; a negative balance means a missing EARN event in the feed)
Both are counted; ``--param strict_balance=true`` turns negative balances into a failure.
"""
import collections
import datetime

from pyspark.sql import Window
from pyspark.sql import functions as F

from store_analytics.common.constants import LOYALTY_EVENT_TYPES
from store_analytics.common.dataframe_utils import add_audit_columns, deduplicate
from store_analytics.common.date_utils import add_days, date_range, format_date, parse_date
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core.surrogate_keys import UNKNOWN_SK, lookup_surrogate_key

DEFAULT_BALANCE_LOOKBACK_DAYS = 730
DEFAULT_LATE_WINDOW_DAYS = 7

#: allowed sign of ``points`` per event type: 1 = >= 0, -1 = <= 0, 0 = must be 0, None = any
POINT_SIGN_RULES = collections.OrderedDict([
    ("EARN", 1),
    ("REDEEM", -1),
    ("EXPIRE", -1),
    ("ADJUST", None),
    ("TIER_CHANGE", 0),
])

FACT_LEDGER_COLUMNS = (
    "event_id", "customer_sk", "loyalty_id", "event_type", "points", "running_points_balance", "txn_id", "store_sk",
    "channel", "reason_cd", "tier_before", "tier_after", "event_ts", "load_ts", "event_dt",
)


def prepare_events(stage_df):
    """One row per ``event_id`` (latest load), normalised codes, ``event_dt`` from the timestamp if missing."""
    latest = deduplicate(stage_df, ["event_id"], ["load_ts", "ingest_dt"], keep="last")
    return (latest
            .withColumn("event_type", F.upper(F.trim(F.col("event_type"))))
            .withColumn("channel", F.upper(F.coalesce(F.col("channel"), F.lit("STORE"))))
            .withColumn("points", F.coalesce(F.col("points"), F.lit(0)).cast("bigint"))
            .withColumn("tier_before", F.upper(F.col("tier_before")))
            .withColumn("tier_after", F.upper(F.coalesce(F.col("tier_after"), F.col("tier_before"))))
            .withColumn("event_dt", F.coalesce(F.col("event_dt"), F.date_format(F.col("event_ts"), "yyyy-MM-dd"))))


def sign_violations(events_df):
    """Events whose points contradict :data:`POINT_SIGN_RULES`, plus unknown event types."""
    violation = F.when(~F.col("event_type").isin(*LOYALTY_EVENT_TYPES), F.lit("UNKNOWN_EVENT_TYPE"))
    for event_type, sign in POINT_SIGN_RULES.items():
        if sign == 1:
            violation = violation.when((F.col("event_type") == event_type) & (F.col("points") < 0),
                                       F.lit("NEGATIVE_" + event_type))
        elif sign == -1:
            violation = violation.when((F.col("event_type") == event_type) & (F.col("points") > 0),
                                       F.lit("POSITIVE_" + event_type))
        elif sign == 0:
            violation = violation.when((F.col("event_type") == event_type) & (F.col("points") != 0),
                                       F.lit("POINTS_ON_" + event_type))
    return events_df.withColumn("violation_cd", violation).where(F.col("violation_cd").isNotNull())


def prior_balances(ledger_df, before_dt, lookback_days=DEFAULT_BALANCE_LOOKBACK_DAYS):
    """Balance per member before ``before_dt``: the running balance of the last ledger row.

    ``ledger_df`` is fact_loyalty_ledger (any partitions; rows on or after ``before_dt`` and
    older than the lookback are ignored here, the job prunes partitions when reading).
    Returns loyalty_id, opening_balance, last_event_ts.
    """
    upper = format_date(parse_date(before_dt))
    lower = format_date(add_days(parse_date(before_dt), -int(lookback_days)))
    history = ledger_df.where((F.col("event_dt") < upper) & (F.col("event_dt") >= lower))
    last = Window.partitionBy("loyalty_id").orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    return (history.withColumn("_rn", F.row_number().over(last))
            .where(F.col("_rn") == 1)
            .select("loyalty_id",
                    F.col("running_points_balance").cast("bigint").alias("opening_balance"),
                    F.col("event_ts").alias("last_event_ts")))


def compute_running_balance(events_df, prior_df=None):
    """``running_points_balance`` after each event (opening balance + cumulative points).

    Members without a prior row start at 0 (new enrolments).  Ties on ``event_ts`` are
    broken by ``event_id`` so reruns produce identical balances.
    """
    events = events_df
    if prior_df is not None:
        events = events.join(prior_df.select("loyalty_id", "opening_balance"), "loyalty_id", "left")
    else:
        events = events.withColumn("opening_balance", F.lit(None).cast("bigint"))
    ordered = Window.partitionBy("loyalty_id").orderBy(F.col("event_ts").asc(), F.col("event_id").asc()) \
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    running = F.coalesce(F.col("opening_balance"), F.lit(0)) + F.sum("points").over(ordered)
    return events.withColumn("running_points_balance", running.cast("bigint")).drop("opening_balance")


def negative_balances(ledger_df):
    """Ledger rows whose running balance is below zero."""
    return ledger_df.where(F.col("running_points_balance") < 0)


def tier_movements(ledger_df):
    """Tier upgrades/downgrades in the built range (``tier_before`` != ``tier_after``)."""
    from store_analytics.common.business_rules import LOYALTY_TIER_RANKS
    entries = []
    for tier, rank in LOYALTY_TIER_RANKS.items():
        entries.extend([F.lit(tier), F.lit(rank)])
    ranks = F.create_map(*entries)
    moved = ledger_df.where(F.col("tier_before").isNotNull() & (F.col("tier_before") != F.col("tier_after")))
    direction = F.when(ranks[F.col("tier_after")] > ranks[F.col("tier_before")], F.lit("UPGRADE")) \
        .otherwise(F.lit("DOWNGRADE"))
    return moved.withColumn("direction", direction)


#: finance values an outstanding point at half a cent (SynthRewards terms 2019, 200 points = 1 USD)
DEFAULT_POINT_VALUE_USD = 0.005


def closing_balances(ledger_df):
    """Balance of every member after the last event of the built range (loyalty_id, closing_balance)."""
    last = Window.partitionBy("loyalty_id").orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    return (ledger_df.withColumn("_rn", F.row_number().over(last)).where(F.col("_rn") == 1)
            .select("loyalty_id", F.col("running_points_balance").alias("closing_balance")))


def points_liability(ledger_df, point_value_usd=DEFAULT_POINT_VALUE_USD):
    """(outstanding points, USD liability) over the members active in the range - finance month-end input.

    Negative closing balances are ignored for the liability (they are data errors, not
    receivables).
    """
    row = closing_balances(ledger_df).agg(
        F.sum(F.when(F.col("closing_balance") > 0, F.col("closing_balance")).otherwise(0)).alias("points")
    ).collect()[0]
    points = int(row["points"] or 0)
    return points, round(points * float(point_value_usd), 2)


def attach_ledger_keys(events_df, customers_df, stores_df):
    keyed = lookup_surrogate_key(events_df, customers_df, ["loyalty_id"], ["loyalty_id"], "customer_sk",
                                 as_of_col="event_ts")
    return lookup_surrogate_key(keyed, stores_df, ["store_id"], ["store_id"], "store_sk", broadcast=True)


def build_ledger(stage_df, prior_df, customers_df, stores_df):
    """Stage events -> ledger rows with balances and keys (pure; the job adds I/O and checks)."""
    events = prepare_events(stage_df)
    with_balance = compute_running_balance(events, prior_df)
    return attach_ledger_keys(with_balance, customers_df, stores_df)


def finalize_ledger(df):
    return add_audit_columns(df).select(*FACT_LEDGER_COLUMNS)


class FactLoyaltyLedgerBuildJob(SparkJob):
    """Build fact_loyalty_ledger from the earliest affected event date through the run date."""

    job_name = "build_fact_loyalty_ledger"
    pipeline = "customer_360"
    input_tables = (
        Tables.STG_LOYALTY_EVENTS,
        Tables.FACT_LOYALTY_LEDGER,
        Tables.DIM_CUSTOMER,
        Tables.DIM_STORE,
    )
    output_tables = (Tables.FACT_LOYALTY_LEDGER,)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(FactLoyaltyLedgerBuildJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.lookback_days = self.param("balance_lookback_days", DEFAULT_BALANCE_LOOKBACK_DAYS, cast=int)
        self.window_days = self.param(
            "late_window_days", self.config.get_int("business.late_arrival_window_days", DEFAULT_LATE_WINDOW_DAYS),
            cast=int)
        self.strict_balance = self.param("strict_balance", False, cast=bool)
        if self.lookback_days < 1:
            raise ConfigError("balance_lookback_days must be positive", key="balance_lookback_days")

    def start_date(self):
        """First event date to rebuild: earliest staged event date inside the window, or the run date.

        ``--param start_date=`` forces an earlier start (replay after a feed correction);
        everything from there to the run date is rebuilt.
        """
        forced = self.param("start_date", None, cast=datetime.date)
        if forced is not None:
            if forced > self.run_date:
                raise ConfigError("start_date %s is after the run date" % forced, key="start_date")
            return forced
        oldest = format_date(add_days(self.run_date, -self.window_days))
        fresh = self.read_table(Tables.STG_LOYALTY_EVENTS,
                                "event_dt BETWEEN '%s' AND '%s' AND ingest_dt = '%s'"
                                % (oldest, self.run_date_str, self.run_date_str),
                                columns=["event_id", "event_dt", "ingest_dt"])
        earliest = fresh.agg(F.min("event_dt")).collect()[0][0]
        if earliest and earliest < self.run_date_str:
            self.logger.info("Late loyalty events back to %s; rebuilding the ledger from there", earliest)
            return parse_date(earliest)
        return self.run_date

    def execute(self):
        start = self.start_date()
        dates = [format_date(d) for d in date_range(start, self.run_date)]
        self.add_metric("ledger_dates", "%s..%s" % (dates[0], dates[-1]))

        stage = self.read_table(Tables.STG_LOYALTY_EVENTS, {"event_dt": dates})
        history_start = format_date(add_days(start, -self.lookback_days))
        ledger = self.read_table(Tables.FACT_LOYALTY_LEDGER,
                                 "event_dt >= '%s' AND event_dt < '%s'" % (history_start, dates[0]),
                                 columns=["event_id", "loyalty_id", "running_points_balance", "event_ts", "event_dt"])
        customers = self.read_table(Tables.DIM_CUSTOMER, columns=["customer_sk", "loyalty_id", "effective_start_ts",
                                                                  "effective_end_ts", "is_current"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_sk", "store_id"])

        prior = self.persist(prior_balances(ledger, dates[0], self.lookback_days))
        built = self.persist(build_ledger(stage, prior, customers, stores))
        return self._validate_and_write(built, dates)

    def _validate_and_write(self, built, dates):
        counts = built.agg(
            F.count(F.lit(1)).alias("events"),
            F.countDistinct("loyalty_id").alias("members"),
            F.sum(F.when(F.col("customer_sk") == UNKNOWN_SK, 1).otherwise(0)).alias("unknown_member"),
            F.sum(F.when(F.col("points") > 0, F.col("points")).otherwise(0)).alias("points_issued"),
            F.sum(F.when(F.col("points") < 0, -F.col("points")).otherwise(0)).alias("points_used"),
        ).collect()[0]
        events = int(counts["events"] or 0)
        self.add_metric("ledger_events", events)
        self.add_metric("ledger_members", int(counts["members"] or 0))
        self.add_metric("unknown_member_events", int(counts["unknown_member"] or 0))
        self.add_metric("points_issued", int(counts["points_issued"] or 0))
        self.add_metric("points_used", int(counts["points_used"] or 0))
        if events == 0:
            return self.skip("no loyalty events for %s..%s" % (dates[0], dates[-1]))

        violations = dict((r["violation_cd"], int(r["count"])) for r in
                          sign_violations(built).groupBy("violation_cd").count().collect())
        self.add_metric("sign_violations", sum(violations.values()))
        if violations:
            self.logger.warning("Points sign violations in the loyalty feed: %s", violations)

        negative = negative_balances(built)
        negative_rows = negative.count()
        self.add_metric("negative_balance_rows", negative_rows)
        if negative_rows:
            members = [r["loyalty_id"] for r in negative.select("loyalty_id").distinct().limit(10).collect()]
            message = ("%d ledger row(s) with a negative points balance (members %s) - missing EARN events?"
                       % (negative_rows, ", ".join(members)))
            if self.strict_balance:
                raise DataQualityError(message, rule_id="FLL_NEGATIVE_BALANCE",
                                       details={"rows": negative_rows, "members": members})
            self.logger.warning(message)

        movements = dict((r["direction"], int(r["count"])) for r in
                         tier_movements(built).groupBy("direction").count().collect())
        self.add_metric("tier_upgrades", movements.get("UPGRADE", 0))
        self.add_metric("tier_downgrades", movements.get("DOWNGRADE", 0))
        if counts["unknown_member"]:
            self.logger.warning("%d event(s) for loyalty ids missing in dim_customer (enrolment CDC lag)",
                                counts["unknown_member"])
        points, liability = points_liability(
            built, self.config.get_float("loyalty.point_value_usd", DEFAULT_POINT_VALUE_USD))
        self.add_metric("outstanding_points_active_members", points)
        self.add_metric("points_liability_usd_active_members", liability)
        self.write_table(finalize_ledger(built), Tables.FACT_LOYALTY_LEDGER, partition_cols=["event_dt"])
        return collections.OrderedDict([("event_dates", ",".join(dates))])


if __name__ == "__main__":  # pragma: no cover
    import sys
    sys.exit(FactLoyaltyLedgerBuildJob.main())
