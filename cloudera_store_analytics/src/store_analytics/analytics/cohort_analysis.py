"""
Cohort retention analysis -- monthly export for Loyalty Finance.

Definitions (agreed with loyalty finance in 2022, ported from the cohort retention notebook,
RDE-1745):

* cohort = ``cohort_month`` of synth_features.customer_ltv_history (month of first purchase);
* a customer is *active* in a month when ``months_active`` (cumulative count of months with a
  purchase) increased against the previous monthly snapshot -- the cohort month itself counts
  as active;
* retention(c, k) = active customers of cohort c in month c + k / cohort size;
* sales history starts 2019-01, so cohorts before ``first_cohort`` (2019-07) are left-censored
  and excluded.

Outputs under ``/data/synthmart/exports/cohort_retention/<yyyymmdd>/``:
``matrix/`` (cohort_month x region x k: size, active, retention, average cumulative net),
``curves/`` (average retention per k, before / after the comparison month -- the April 2021
programme relaunch by default) and ``summary.json`` with the exponential decay fit used by the
FY budget model (retention(k) ~ r3 x d^(k-3) for k >= 3).

Runs monthly after the LTV history snapshot of the previous month is written.
"""
import collections
import json
import logging
import math

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window

from store_analytics.common.date_utils import add_months, month_id, months_between, parse_date, parse_month_id
from store_analytics.common.exceptions import ConfigError, PartitionNotFoundError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOGGER = logging.getLogger(__name__)

EXPORT_NAME = "cohort_retention"
DEFAULT_FIRST_COHORT = "2019-07"
DEFAULT_MAX_K = 24
DEFAULT_COMPARE_MONTH = "2021-04"
DEFAULT_MIN_COHORT_SIZE = 50
DECAY_FIT_FROM_K = 3
ALL_REGIONS = "ALL"

CURVE_SCHEMA = T.StructType([
    T.StructField("cohort_group", T.StringType(), False),
    T.StructField("months_since_first_purchase", T.IntegerType(), False),
    T.StructField("cohorts", T.IntegerType(), True),
    T.StructField("customers", T.LongType(), True),
    T.StructField("avg_retention_pct", T.DoubleType(), True),
    T.StructField("weighted_retention_pct", T.DoubleType(), True),
])


def last_complete_month(run_date):
    """Snapshot month analysed on ``run_date``: the calendar month before it."""
    run_date = parse_date(run_date)
    return month_id(add_months(run_date.replace(day=1), -1))


def monthly_activity(history_df, first_cohort, last_month):
    """Per customer and snapshot month: cohort, k and whether the customer was active.

    ``months_active`` is cumulative, so the month is active when it grew against the
    previous snapshot of the same customer (or, for the first snapshot, when it is >= 1).
    """
    frame = (history_df
             .where(F.col("snapshot_month").between(first_cohort, last_month))
             .where(F.col("cohort_month") >= first_cohort)
             .where(F.col("cohort_month") <= F.col("snapshot_month"))
             .select("customer_sk", "loyalty_id", "cohort_month", "snapshot_month", "months_active",
                     F.col("cumulative_net_amt").cast("double").alias("cumulative_net_amt")))
    by_customer = Window.partitionBy("customer_sk").orderBy("snapshot_month")
    previous = F.lag("months_active").over(by_customer)
    k = (F.months_between(F.to_date(F.concat(F.col("snapshot_month"), F.lit("-01"))),
                          F.to_date(F.concat(F.col("cohort_month"), F.lit("-01"))))).cast("int")
    active = (F.when(F.col("snapshot_month") == F.col("cohort_month"), F.lit(True))
               .when(previous.isNull(), F.coalesce(F.col("months_active"), F.lit(0)) >= 1)
               .otherwise(F.col("months_active") > previous))
    return (frame
            .withColumn("months_since_first_purchase", k)
            .withColumn("is_active", active))


def attach_region(activity, customers_df, stores_df):
    """Region of the customer (address, else preferred store), UNK when unknown."""
    profile = customers_df.select("customer_sk", F.col("address.region_cd").alias("address_region_cd"),
                                  "preferred_store_id")
    stores = F.broadcast(stores_df.select(F.col("store_id").alias("preferred_store_id"),
                                          F.col("region_cd").alias("store_region_cd")))
    regions = (profile.join(stores, "preferred_store_id", "left")
               .select("customer_sk",
                       F.coalesce(F.col("address_region_cd"), F.col("store_region_cd"), F.lit("UNK")).alias("region_cd")))
    return activity.join(regions, "customer_sk", "left").fillna({"region_cd": "UNK"})


def retention_matrix(activity, max_k=DEFAULT_MAX_K, include_all_regions=True):
    """cohort_month x region_cd x k with cohort size, active customers and retention %."""
    scoped = activity.where(F.col("months_since_first_purchase").between(0, int(max_k)))
    frames = [scoped]
    if include_all_regions:
        frames.append(scoped.withColumn("region_cd", F.lit(ALL_REGIONS)))
    union = frames[0]
    for frame in frames[1:]:
        union = union.unionByName(frame)
    sizes = (union.where(F.col("months_since_first_purchase") == 0)
             .groupBy("cohort_month", "region_cd")
             .agg(F.countDistinct("customer_sk").alias("cohort_size")))
    cells = (union.groupBy("cohort_month", "region_cd", "months_since_first_purchase")
             .agg(F.countDistinct(F.when(F.col("is_active"), F.col("customer_sk"))).alias("active_customers"),
                  F.avg("cumulative_net_amt").alias("avg_cumulative_net_amt")))
    return (cells.join(sizes, ["cohort_month", "region_cd"])
            .withColumn("retention_pct",
                        F.round(F.col("active_customers") / F.col("cohort_size") * 100.0, 4))
            .withColumn("avg_cumulative_net_amt", F.round(F.col("avg_cumulative_net_amt"), 2))
            .select("cohort_month", "region_cd", "months_since_first_purchase", "cohort_size", "active_customers",
                    "retention_pct", "avg_cumulative_net_amt"))


def average_curves(matrix_rows, compare_month, min_cohort_size=DEFAULT_MIN_COHORT_SIZE, last_month=None):
    """Average retention per k for cohorts before / from ``compare_month`` (chain level).

    Pure Python over the collected ALL-region rows (<= cohorts x 25 rows).  Only cohorts with
    at least ``min_cohort_size`` customers count; ``avg`` is the plain mean over cohorts,
    ``weighted`` weights by cohort size (finance uses the weighted one, see the notebook).
    """
    groups = collections.defaultdict(list)
    for row in matrix_rows:
        if row["region_cd"] != ALL_REGIONS or int(row["cohort_size"]) < int(min_cohort_size):
            continue
        group = "PRE" if row["cohort_month"] < compare_month else "POST"
        groups[(group, int(row["months_since_first_purchase"]))].append(row)
    curves = []
    for (group, k) in sorted(groups):
        rows = groups[(group, k)]
        sizes = sum(int(r["cohort_size"]) for r in rows)
        active = sum(int(r["active_customers"]) for r in rows)
        mean = sum(float(r["retention_pct"]) for r in rows) / len(rows)
        curves.append((group, k, len(rows), int(sizes), round(mean, 4),
                       round(100.0 * active / sizes, 4) if sizes else None))
    return curves


def region_retention_gaps(matrix_rows, ks=(1, 3, 12), min_cohort_size=DEFAULT_MIN_COHORT_SIZE):
    """Size-weighted retention per region at the given k, and its gap to the chain in pp.

    Returns ``{k: [(region_cd, retention_pct, gap_pp), ...]}`` sorted by gap (weakest first).
    The R04 Coastal gap (Canadian stores) is what RDE-2362 follows up.
    """
    sums = collections.defaultdict(lambda: [0, 0])
    for row in matrix_rows:
        k = int(row["months_since_first_purchase"])
        if k not in ks or int(row["cohort_size"]) < int(min_cohort_size):
            continue
        cell = sums[(k, row["region_cd"])]
        cell[0] += int(row["active_customers"])
        cell[1] += int(row["cohort_size"])
    gaps = {}
    for k in ks:
        chain = sums.get((k, ALL_REGIONS))
        if not chain or not chain[1]:
            continue
        chain_pct = 100.0 * chain[0] / chain[1]
        regions = []
        for (cell_k, region), (active, size) in sums.items():
            if cell_k != k or region == ALL_REGIONS or not size:
                continue
            pct = 100.0 * active / size
            regions.append((region, round(pct, 2), round(pct - chain_pct, 2)))
        gaps[k] = sorted(regions, key=lambda item: (item[2], item[0]))
    return gaps


def fit_decay(curve_points, from_k=DECAY_FIT_FROM_K):
    """Least squares fit of log(retention) = log(r_from) + (k - from_k) log(d) for k >= from_k.

    Returns ``{"r_from_pct", "monthly_decay", "annual_decay", "points"}`` or None with fewer
    than three usable points.
    """
    points = [(int(k), float(value)) for k, value in curve_points if int(k) >= from_k and value and value > 0]
    if len(points) < 3:
        return None
    xs = [k - from_k for k, _ in points]
    ys = [math.log(value) for _, value in points]
    n = float(len(points))
    mean_x, mean_y = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mean_x) ** 2 for x in xs)
    if sxx == 0:
        return None
    slope = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / sxx
    intercept = mean_y - slope * mean_x
    decay = math.exp(slope)
    return {"r_from_pct": round(math.exp(intercept), 4), "monthly_decay": round(decay, 4),
            "annual_decay": round(decay ** 12, 4), "points": int(n), "from_k": from_k}


class CohortAnalysisJob(SparkJob):
    """Monthly acquisition-cohort retention matrix and decay fit for loyalty finance."""

    job_name = "analysis_cohort_analysis"
    pipeline = "customer_ltv"
    input_tables = (Tables.FEAT_CUSTOMER_LTV_HISTORY, Tables.V_CUSTOMER_CURRENT, Tables.DIM_STORE)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/exports/cohort_retention",)
    spark_profile = "medium"

    def settings(self):
        first_cohort = str(self.param("first_cohort", self.config.get("cohort_analysis.first_cohort",
                                                                       DEFAULT_FIRST_COHORT)))
        compare_month = str(self.param("compare_month", self.config.get("cohort_analysis.compare_month",
                                                                         DEFAULT_COMPARE_MONTH)))
        last_month = str(self.param("snapshot_month") or last_complete_month(self.run_date))
        for name, value in (("first_cohort", first_cohort), ("compare_month", compare_month),
                            ("snapshot_month", last_month)):
            try:
                parse_month_id(value)
            except ValueError:
                raise ConfigError("%s must be YYYY-MM, got %r" % (name, value), key=name)
        if first_cohort > last_month:
            raise ConfigError("first_cohort %s is after the snapshot month %s" % (first_cohort, last_month),
                              key="first_cohort")
        return {
            "first_cohort": first_cohort,
            "last_month": last_month,
            "compare_month": compare_month,
            "max_k": int(self.param("max_k", DEFAULT_MAX_K)),
            "min_cohort_size": int(self.param("min_cohort_size", DEFAULT_MIN_COHORT_SIZE)),
            "sample_mod": int(self.param("sample_mod", 0) or 0),
        }

    def load_history(self, settings):
        history = self.read_table(Tables.FEAT_CUSTOMER_LTV_HISTORY,
                                  "snapshot_month BETWEEN '%s' AND '%s'" % (settings["first_cohort"],
                                                                           settings["last_month"]),
                                  columns=["customer_sk", "loyalty_id", "cohort_month", "months_active",
                                           "cumulative_net_amt", "snapshot_month"])
        if settings["sample_mod"] > 1:
            # deterministic sample for ad hoc runs on the etl queue (same as the notebook)
            history = history.where((F.col("customer_sk") % settings["sample_mod"]) == 3)
        latest = history.agg(F.max("snapshot_month").alias("latest")).collect()[0]["latest"]
        if latest is None or latest < settings["last_month"]:
            raise PartitionNotFoundError("customer_ltv_history has no snapshot %s (latest %s)"
                                         % (settings["last_month"], latest),
                                         table=Tables.FEAT_CUSTOMER_LTV_HISTORY,
                                         partition="snapshot_month=%s" % settings["last_month"])
        return history

    def execute(self):
        settings = self.settings()
        history = self.load_history(settings)
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk", "address", "preferred_store_id"])
        stores = self.read_table(Tables.DIM_STORE, columns=["store_id", "region_cd"])

        activity = monthly_activity(history, settings["first_cohort"], settings["last_month"])
        activity = attach_region(activity, customers, stores)
        matrix = self.persist(retention_matrix(activity, settings["max_k"]))
        chain_rows = matrix.where(F.col("region_cd") == ALL_REGIONS).collect()
        if not chain_rows:
            return self.skip("no cohorts between %s and %s" % (settings["first_cohort"], settings["last_month"]))

        curves = average_curves(chain_rows, settings["compare_month"], settings["min_cohort_size"])
        fits = {}
        for group in ("PRE", "POST"):
            points = [(k, weighted) for g, k, _, _, _, weighted in curves if g == group]
            fits[group] = fit_decay(points)
        cohorts = sorted(set(row["cohort_month"] for row in chain_rows))
        summary = collections.OrderedDict([
            ("snapshot_month", settings["last_month"]),
            ("first_cohort", settings["first_cohort"]),
            ("compare_month", settings["compare_month"]),
            ("cohorts", len(cohorts)),
            ("customers", int(sum(int(r["cohort_size"]) for r in chain_rows
                                  if int(r["months_since_first_purchase"]) == 0))),
            ("decay_pre", fits.get("PRE")),
            ("decay_post", fits.get("POST")),
        ])
        for k in (1, 3, 12):
            pre = [c for c in curves if c[0] == "PRE" and c[1] == k]
            post = [c for c in curves if c[0] == "POST" and c[1] == k]
            if pre and post and pre[0][5] is not None and post[0][5] is not None:
                summary["retention_gap_m%d_pp" % k] = round(post[0][5] - pre[0][5], 2)

        region_rows = matrix.where(F.col("months_since_first_purchase").isin(1, 3, 12)).collect()
        gaps = region_retention_gaps(region_rows, min_cohort_size=settings["min_cohort_size"])
        summary["region_gaps_pp"] = dict(("M%d" % k, dict((r, gap) for r, _, gap in rows)) for k, rows in gaps.items())

        self.write_export(matrix, "matrix")
        self.write_export(self.spark.createDataFrame(curves, CURVE_SCHEMA), "curves")
        self.write_summary(summary)

        metrics = collections.OrderedDict([("snapshot_month", settings["last_month"]),
                                           ("cohorts", summary["cohorts"]), ("customers", summary["customers"]),
                                           ("matrix_rows_chain", len(chain_rows))])
        for group, fit in fits.items():
            if fit:
                metrics["monthly_decay_%s" % group.lower()] = fit["monthly_decay"]
        for key, value in summary.items():
            if key.startswith("retention_gap"):
                metrics[key] = value
        longest_k = max(gaps) if gaps else None
        if longest_k is not None and gaps[longest_k]:
            region, _, gap = gaps[longest_k][0]
            metrics["weakest_region"] = region
            metrics["weakest_region_gap_m%d_pp" % longest_k] = gap
        return metrics

    # ---------------------------------------------------------------------------------- exports
    def export_dir(self):
        return self.paths.export_dir(EXPORT_NAME, self.run_date)

    def write_export(self, df, name):
        path = "%s/%s" % (self.export_dir(), name)
        if self.dry_run:
            self.logger.info("[dry-run] not writing %s", path)
            return path
        (df.orderBy(*df.columns[:3]).coalesce(1).write.mode("overwrite").option("header", "true")
           .csv(self.paths.qualify(path)))
        return path

    def write_summary(self, summary):
        from store_analytics.common.hdfs_utils import HdfsClient
        path = "%s/summary.json" % self.export_dir()
        HdfsClient(self.config, dry_run=self.dry_run).write_text(path, json.dumps(summary, indent=2, default=str))
        return path


def cohort_age_months(cohort_month, snapshot_month):
    """Months between two YYYY-MM ids (k of the newest cell of a cohort)."""
    return months_between(parse_month_id(cohort_month), parse_month_id(snapshot_month))


if __name__ == "__main__":
    import sys
    sys.exit(CohortAnalysisJob.main())
