"""
Late arriving data: which rows of a batch belong to earlier business dates, and which
date partitions have to be rebuilt because of them.

Stores that lose connectivity buffer receipts on the register and upload them with the
next day's file (sometimes after a long weekend).  The receipt keeps its real business
date, so the 2024-01-15 file can carry sales of 2024-01-14.  Downstream that means:

* staging writes the row into the ``business_dt=2024-01-14`` partition (merged with the rows
  staged from the 2024-01-14 file, see ``StageJob.merge_with_existing``);
* the fact builders rebuild ``sale_dt=2024-01-14`` as well as the run date and flag the rows
  with ``is_late_arrival``; the marts for that date are re-run by the daily workflow.

Rows older than ``business.late_arrival_window_days`` (default 7) are not merged
automatically - rewriting a closed fiscal period changes finance numbers that were already
reported.  They are classified ``BEYOND_WINDOW`` and staging routes them to the reject
directory for the replay runbook (scripts/replay_failed_partitions.py).

Classification of a row with business date ``d`` for run date ``r`` and window ``w``::

    d == r              ON_TIME
    r - w <= d < r      LATE
    d <  r - w          BEYOND_WINDOW
    d >  r              FUTURE         (clock problems on the register; rejected by staging)
    d is NULL           UNDATED        (unparseable timestamp; rejected by staging)
"""
import datetime
import logging
from collections import OrderedDict, namedtuple

from pyspark.sql import functions as F

from store_analytics.common.config_loader import as_job_config
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.exceptions import ConfigError

LOG = logging.getLogger(__name__)

DEFAULT_WINDOW_DAYS = 7
MAX_WINDOW_DAYS = 62
ARRIVAL_CLASS_COL = "arrival_class"
LATE_FLAG_COL = "is_late_arrival"
LAG_DAYS_COL = "arrival_lag_days"

ON_TIME = "ON_TIME"
LATE = "LATE"
BEYOND_WINDOW = "BEYOND_WINDOW"
FUTURE = "FUTURE"
UNDATED = "UNDATED"
ARRIVAL_CLASSES = (ON_TIME, LATE, BEYOND_WINDOW, FUTURE, UNDATED)

LateArrivalSummary = namedtuple("LateArrivalSummary",
                                "run_date window_days total on_time late beyond_window future undated "
                                "late_dates max_lag_days")


def _date_value(column_name):
    """The partition / date column as a DATE, whatever its storage type (STRING partitions)."""
    return F.to_date(F.col(column_name).cast("string"))


class LateArrivingHandler(object):
    """Classifies batches by arrival lag; see the module docstring.

    :param spark: SparkSession (used for the optional late-arrival audit file only).
    :param config: JobConfig or dict; reads ``business.late_arrival_window_days`` and the
        optional ``late_arrival`` section (``audit_enabled``, ``max_late_pct_warn``).
    """

    def __init__(self, spark, config, window_days=None):
        self.spark = spark
        self.config = as_job_config(config)
        configured = window_days if window_days is not None else self.config.get_int(
            "business.late_arrival_window_days", DEFAULT_WINDOW_DAYS)
        self.window_days = self._validate_window(configured)
        self.max_late_pct_warn = self.config.get_float("late_arrival.max_late_pct_warn", 5.0)

    @staticmethod
    def _validate_window(value):
        try:
            days = int(value)
        except (TypeError, ValueError):
            raise ConfigError("late arrival window must be an integer number of days, got %r" % (value,),
                              key="business.late_arrival_window_days")
        if days < 0 or days > MAX_WINDOW_DAYS:
            raise ConfigError("late arrival window of %d days is outside 0..%d" % (days, MAX_WINDOW_DAYS),
                              key="business.late_arrival_window_days")
        return days

    def _window(self, window_days):
        return self.window_days if window_days is None else self._validate_window(window_days)

    def window_start(self, run_date, window_days=None):
        """Oldest business date that is still merged automatically for ``run_date``."""
        return parse_date(run_date) - datetime.timedelta(days=self._window(window_days))

    # ------------------------------------------------------------------------------------
    # row level
    # ------------------------------------------------------------------------------------
    def classify(self, df, date_col, run_date, window_days=None, out_col=ARRIVAL_CLASS_COL):
        """Add ``out_col`` (ON_TIME / LATE / BEYOND_WINDOW / FUTURE / UNDATED) and the lag in days."""
        run = parse_date(run_date)
        oldest = self.window_start(run, window_days)
        value = _date_value(date_col)
        run_lit = F.lit(format_date(run)).cast("date")
        oldest_lit = F.lit(format_date(oldest)).cast("date")
        arrival = (F.when(value.isNull(), F.lit(UNDATED))
                    .when(value == run_lit, F.lit(ON_TIME))
                    .when(value > run_lit, F.lit(FUTURE))
                    .when(value >= oldest_lit, F.lit(LATE))
                    .otherwise(F.lit(BEYOND_WINDOW)))
        return (df.withColumn(out_col, arrival)
                  .withColumn(LAG_DAYS_COL, F.datediff(run_lit, value)))

    def flag_late_arrivals(self, df, date_col, run_date, flag_col=LATE_FLAG_COL):
        """Boolean ``flag_col``: True when the row's date is before the run date."""
        run_lit = F.lit(format_date(parse_date(run_date))).cast("date")
        value = _date_value(date_col)
        return df.withColumn(flag_col, F.coalesce(value < run_lit, F.lit(False)))

    def split_on_time_and_late(self, df, date_col, run_date):
        """``(on_time_df, late_df)``.

        ``late_df`` holds rows dated inside the window before the run date.  Rows beyond the
        window, in the future or without a date are in neither frame - use
        :meth:`beyond_window` / :meth:`classify` to route them.
        """
        classified = self.classify(df, date_col, run_date)
        on_time = classified.filter(F.col(ARRIVAL_CLASS_COL) == ON_TIME).drop(ARRIVAL_CLASS_COL, LAG_DAYS_COL)
        late = classified.filter(F.col(ARRIVAL_CLASS_COL) == LATE).drop(ARRIVAL_CLASS_COL, LAG_DAYS_COL)
        return on_time, late

    def beyond_window(self, df, date_col, run_date, window_days=None):
        """Rows too old (or future/undated) to be merged automatically, with their class."""
        classified = self.classify(df, date_col, run_date, window_days)
        return classified.filter(F.col(ARRIVAL_CLASS_COL).isin(BEYOND_WINDOW, FUTURE, UNDATED))

    def within_window(self, df, date_col, run_date, window_days=None):
        """Rows that are ON_TIME or LATE (the ones a job may write)."""
        classified = self.classify(df, date_col, run_date, window_days)
        return (classified.filter(F.col(ARRIVAL_CLASS_COL).isin(ON_TIME, LATE))
                          .drop(ARRIVAL_CLASS_COL, LAG_DAYS_COL))

    # ------------------------------------------------------------------------------------
    # partition level
    # ------------------------------------------------------------------------------------
    def affected_partitions(self, df, date_col, run_date, window_days=None):
        """Sorted ``YYYY-MM-DD`` values of ``date_col`` inside the window (run date included).

        This is a distinct over one column, at most window + 1 values reach the driver.
        """
        run = parse_date(run_date)
        oldest = self.window_start(run, window_days)
        value = _date_value(date_col)
        rows = (df.select(F.date_format(value, "yyyy-MM-dd").alias("d"))
                  .where(value.between(F.lit(format_date(oldest)).cast("date"), F.lit(format_date(run)).cast("date")))
                  .distinct()
                  .collect())
        return sorted(row["d"] for row in rows if row["d"])

    def late_partitions(self, df, date_col, run_date, window_days=None):
        """Like :meth:`affected_partitions` but without the run date itself."""
        run_str = format_date(parse_date(run_date))
        return [d for d in self.affected_partitions(df, date_col, run_date, window_days) if d != run_str]

    @staticmethod
    def partition_predicate(column, dates):
        """``"sale_dt IN ('2024-01-14', '2024-01-15')"`` (``"1 = 0"`` for an empty list)."""
        values = sorted(set(format_date(parse_date(d)) for d in dates))
        if not values:
            return "1 = 0"
        return "%s IN (%s)" % (column, ", ".join("'%s'" % v for v in values))

    def rewrite_frame(self, existing_df, incoming_df, key_cols, drop_existing_where=None):
        """Rows to write back into partitions touched by ``incoming_df``.

        Existing rows whose key re-appears in the batch are replaced by the incoming version;
        ``drop_existing_where`` (Column or SQL) removes further existing rows, typically the
        ones loaded by an earlier attempt of the same ingest so a re-run is idempotent.
        Columns are matched by name; the result has the incoming frame's column order.
        """
        keys = list(key_cols)
        if not keys:
            raise ConfigError("rewrite_frame needs key columns")
        kept = existing_df
        if drop_existing_where is not None:
            condition = F.expr(drop_existing_where) if isinstance(drop_existing_where, str) else drop_existing_where
            kept = kept.filter(~F.coalesce(condition, F.lit(False)))
        incoming_keys = incoming_df.select(*keys).distinct()
        kept = kept.join(incoming_keys, on=keys, how="left_anti")
        return incoming_df.unionByName(kept.select(*incoming_df.columns))

    # ------------------------------------------------------------------------------------
    # reporting
    # ------------------------------------------------------------------------------------
    def summarize(self, df, date_col, run_date, window_days=None):
        """:class:`LateArrivalSummary` from one aggregation pass (grouped by arrival class/date)."""
        window = self._window(window_days)
        classified = self.classify(df, date_col, run_date, window)
        rows = (classified.groupBy(ARRIVAL_CLASS_COL,
                                   F.date_format(_date_value(date_col), "yyyy-MM-dd").alias("d"),
                                   LAG_DAYS_COL)
                          .count()
                          .collect())
        counts = OrderedDict((name, 0) for name in ARRIVAL_CLASSES)
        late_dates = OrderedDict()
        max_lag = 0
        for row in rows:
            counts[row[ARRIVAL_CLASS_COL]] += row["count"]
            if row[ARRIVAL_CLASS_COL] in (LATE, BEYOND_WINDOW):
                late_dates[row["d"]] = late_dates.get(row["d"], 0) + row["count"]
                max_lag = max(max_lag, row[LAG_DAYS_COL] or 0)
        total = sum(counts.values())
        summary = LateArrivalSummary(format_date(parse_date(run_date)), window, total, counts[ON_TIME],
                                     counts[LATE], counts[BEYOND_WINDOW], counts[FUTURE], counts[UNDATED],
                                     OrderedDict(sorted(late_dates.items())), max_lag)
        self._log_summary(summary)
        return summary

    def _log_summary(self, summary):
        if not summary.total:
            return
        late_pct = 100.0 * (summary.late + summary.beyond_window) / summary.total
        level = logging.WARNING if (late_pct > self.max_late_pct_warn or summary.beyond_window) else logging.INFO
        LOG.log(level, "Arrival profile for %s (window %d days): %d rows, on time %d, late %d (%.2f%%), "
                       "beyond window %d, future %d, undated %d, late dates %s",
                summary.run_date, summary.window_days, summary.total, summary.on_time, summary.late, late_pct,
                summary.beyond_window, summary.future, summary.undated, dict(summary.late_dates) or "-")

    @staticmethod
    def summary_metrics(summary, prefix="late_arrival"):
        """Flat metrics dict for ``execute()`` return values / audit."""
        return OrderedDict([
            ("%s.on_time_rows" % prefix, summary.on_time),
            ("%s.late_rows" % prefix, summary.late),
            ("%s.beyond_window_rows" % prefix, summary.beyond_window),
            ("%s.future_rows" % prefix, summary.future),
            ("%s.undated_rows" % prefix, summary.undated),
            ("%s.late_dates" % prefix, ",".join(summary.late_dates) or ""),
            ("%s.max_lag_days" % prefix, summary.max_lag_days),
        ])

    def record_audit(self, job_name, summary, hdfs_client=None, paths=None):
        """Write the summary as JSON under ``<control_root>/late_arrivals/<job>/<run_date>.json``.

        Disabled unless ``late_arrival.audit_enabled``; the finance close checklist reads these
        files to see which closed days were touched.  Failures are logged, never raised.
        """
        if not self.config.get_bool("late_arrival.audit_enabled", False):
            return None
        if not (summary.late or summary.beyond_window):
            return None
        try:
            if hdfs_client is None:
                from store_analytics.common.hdfs_utils import HdfsClient
                hdfs_client = HdfsClient(self.config)
            if paths is None:
                from store_analytics.common.path_registry import HdfsPaths
                paths = HdfsPaths(self.config)
            target = "%s/late_arrivals/%s/%s.json" % (paths.control_root.rstrip("/"), job_name,
                                                     summary.run_date.replace("-", ""))
            payload = dict(summary._asdict())
            payload["late_dates"] = dict(summary.late_dates)
            payload["job_name"] = job_name
            hdfs_client.write_json(target, payload)
            return target
        except Exception as exc:  # pylint: disable=broad-except
            LOG.warning("Could not write the late arrival audit for %s: %s", job_name, exc)
            return None
