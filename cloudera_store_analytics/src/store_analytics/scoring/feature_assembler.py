"""
Customer feature frame for the scoring jobs.

All customer models score from ``synth_features.v_customer_features_latest`` (latest RFM +
behaviour snapshot, latest LTV month).  The assembler

1. reads the view (only the columns the requested models need) and checks that its
   ``snapshot_dt`` is recent enough for the run date (``max_feature_lag_days``),
2. restricts it to the scoring population (current, not deleted members; recency cut-off
   per model, e.g. churn only scores customers with a purchase in the last 120 days),
3. adds the derived model inputs defined in ``features.feature_definitions`` -
   ``pref_channel_WEB`` / ``pref_channel_APP`` from ``preferred_channel`` and the eight
   ``share_<DEPARTMENT>`` roll-ups of ``category_share`` - and
4. casts every model input to DOUBLE.  Missing values stay NULL: the tree models route
   them right, the coefficient models impute inside their own transform.

The derived expressions are Spark SQL strings shared with the feature catalogue so the
training notebooks and the scoring job cannot drift apart (RDE-2291 post-mortem: the 4.1.0
retrain computed department shares with a different category mapping than scoring).
"""
import collections
import datetime
import logging

from store_analytics.common.constants import CATEGORIES, DEPARTMENTS
from store_analytics.common.date_utils import format_date, parse_date
from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

KEY_COLUMNS = ("customer_sk", "loyalty_id")
SNAPSHOT_COLUMN = "snapshot_dt"
DEFAULT_MAX_LAG_DAYS = 2
#: model inputs that are not columns of the view
CHANNEL_FLAGS = ("pref_channel_WEB", "pref_channel_APP", "pref_channel_STORE")
#: warn when more than this share of a model input is NULL (percent)
NULL_WARN_PCT = 60.0
NULL_FAIL_PCT = 99.0


def _derived_expression(name):
    """SQL for a derived input; feature_definitions is the source of truth."""
    try:
        from store_analytics.features.feature_definitions import derived_feature_expression
        return derived_feature_expression(name)
    except (ImportError, KeyError):
        pass
    if name.startswith("pref_channel_"):
        return "CAST(preferred_channel = '%s' AS INT)" % name[len("pref_channel_"):]
    if name.startswith("share_"):
        dept_name = name[len("share_"):]
        codes = [code for code, label in DEPARTMENTS.items() if label == dept_name]
        if not codes:
            raise KeyError("unknown department share feature %r" % name)
        return ("COALESCE(aggregate(transform(map_keys(category_share), k -> "
                "CASE WHEN substr(k, 2, 1) = '%s' THEN category_share[k] ELSE 0D END), 0D, "
                "(acc, x) -> acc + x), 0D)" % codes[0][1])
    raise KeyError("%r is not a derived feature" % name)


def is_derived(name):
    return name.startswith("pref_channel_") or name.startswith("share_")


def source_column(name):
    """View column a model input is computed from."""
    if name.startswith("pref_channel_"):
        return "preferred_channel"
    if name.startswith("share_"):
        return "category_share"
    return name


def required_columns(features):
    columns = list(KEY_COLUMNS) + [SNAPSHOT_COLUMN]
    for name in features:
        source = source_column(name)
        if source not in columns:
            columns.append(source)
    return columns


def department_shares(category_share):
    """Pure-Python twin of the share expressions (used by tests and the notebooks).

    ``category_share`` maps category codes (C1010 ...) to shares; categories outside the
    catalogue are ignored like in the SQL version (which only looks at the code digit).
    """
    shares = collections.OrderedDict(("share_%s" % DEPARTMENTS[code], 0.0) for code in sorted(DEPARTMENTS))
    for category_cd, share in (category_share or {}).items():
        if share is None:
            continue
        mapping = CATEGORIES.get(category_cd)
        if mapping is None:
            continue
        shares["share_%s" % DEPARTMENTS[mapping[0]]] += float(share)
    return shares


def derive_row_features(row):
    """Add the derived inputs to a dict row (pure Python, mirrors :meth:`FeatureAssembler.add_derived`)."""
    out = dict(row)
    channel = row.get("preferred_channel")
    for flag in CHANNEL_FLAGS:
        out[flag] = None if channel is None else int(channel == flag[len("pref_channel_"):])
    out.update(department_shares(row.get("category_share")))
    return out


def union_features(feature_lists):
    """Ordered union of several models' inputs."""
    seen, ordered = set(), []
    for features in feature_lists:
        for name in features:
            if name not in seen:
                seen.add(name)
                ordered.append(name)
    return ordered


class FeatureAssembler(object):
    """Build the scoring frame for one or more customer models."""

    def __init__(self, spark, config, run_date, read_table=None, logger=None):
        self.spark = spark
        self.config = config
        self.run_date = parse_date(run_date)
        self._read_table = read_table or (lambda name, partition_filter=None, columns=None:
                                          self._default_read(name, partition_filter, columns))
        self.logger = logger or LOG
        self.snapshot_dt = None
        self.stats = collections.OrderedDict()

    def _default_read(self, table_name, partition_filter=None, columns=None):
        frame = self.spark.table(table_name)
        if partition_filter is not None:
            frame = frame.where(partition_filter)
        if columns:
            frame = frame.select(*columns)
        return frame

    @property
    def max_lag_days(self):
        return int(self.config.get("models.defaults.max_feature_lag_days", DEFAULT_MAX_LAG_DAYS))

    # -- reading ---------------------------------------------------------------------------
    def load_latest(self, features):
        """Columns needed for ``features`` from the latest-features view, freshness checked."""
        frame = self._read_table(Tables.V_CUSTOMER_FEATURES_LATEST)
        available = set(frame.columns)
        wanted = required_columns(features)
        missing = [c for c in wanted if c not in available]
        if missing:
            raise DataQualityError("%s lacks column(s) %s" % (Tables.V_CUSTOMER_FEATURES_LATEST, ", ".join(missing)),
                                   rule_id="SCORING_FEATURE_COLUMNS", details={"missing": missing})
        frame = frame.select(*wanted)
        self.snapshot_dt = self.check_freshness(frame)
        return frame

    def check_freshness(self, frame):
        """Latest ``snapshot_dt`` in ``frame``; raises when it lags the run date too much."""
        from pyspark.sql import functions as F
        row = frame.agg(F.max(SNAPSHOT_COLUMN).alias("snapshot_dt"), F.count(F.lit(1)).alias("rows")).collect()[0]
        if not row["rows"] or row["snapshot_dt"] is None:
            raise PartitionNotFoundError("no customer features available for scoring",
                                         table=Tables.V_CUSTOMER_FEATURES_LATEST)
        snapshot = parse_date(str(row["snapshot_dt"])[:10])
        lag = (self.run_date - snapshot).days
        self.stats["feature_snapshot_dt"] = format_date(snapshot)
        self.stats["feature_rows"] = int(row["rows"])
        self.stats["feature_lag_days"] = lag
        if lag > self.max_lag_days:
            raise PartitionNotFoundError("feature snapshot %s is %d days older than run date %s (max %d)"
                                         % (format_date(snapshot), lag, format_date(self.run_date),
                                            self.max_lag_days),
                                         table=Tables.V_CUSTOMER_FEATURES_LATEST, partition=format_date(snapshot))
        if lag < 0:
            self.logger.warning("Feature snapshot %s is after run date %s (re-run of an old date?)",
                                format_date(snapshot), format_date(self.run_date))
        return snapshot

    # -- population --------------------------------------------------------------------------
    def restrict_population(self, frame, population=None, customers=None):
        """Apply a model's ``population`` block and drop deleted / non-current customers.

        ``customers`` is ``v_customer_current`` (already current-only and not deleted); an
        inner join on customer_sk removes members deleted after the feature snapshot.
        """
        from pyspark.sql import functions as F
        population = dict(population or {})
        max_recency = population.get("max_recency_days")
        if max_recency is not None:
            frame = frame.where(F.col("recency_days").isNotNull() & (F.col("recency_days") <= int(max_recency)))
        if customers is not None and population.get("exclude_deleted", True):
            current = customers.select("customer_sk").distinct()
            frame = frame.join(current, "customer_sk", "inner")
        return frame

    # -- derived inputs ------------------------------------------------------------------------
    def add_derived(self, frame, features):
        from pyspark.sql import functions as F
        for name in features:
            if not is_derived(name) or name in frame.columns:
                continue
            frame = frame.withColumn(name, F.expr(_derived_expression(name)))
        return frame

    @staticmethod
    def cast_features(frame, features):
        from pyspark.sql import functions as F
        keep = [c for c in frame.columns if c not in features]
        return frame.select(*([F.col(c) for c in keep] + [F.col(n).cast("double").alias(n) for n in features]))

    def null_profile(self, frame, features):
        """``{feature: null percent}`` from a single aggregate row."""
        from pyspark.sql import functions as F
        exprs = [F.count(F.lit(1)).alias("__rows")]
        exprs += [F.sum(F.when(F.col(n).isNull(), 1).otherwise(0)).alias(n) for n in features]
        row = frame.agg(*exprs).collect()[0]
        total = row["__rows"] or 0
        profile = collections.OrderedDict()
        for name in features:
            nulls = row[name] or 0
            profile[name] = round(100.0 * nulls / total, 4) if total else 0.0
        return total, profile

    def check_nulls(self, frame, features, fail=True):
        total, profile = self.null_profile(frame, features)
        noisy = dict((n, p) for n, p in profile.items() if p > NULL_WARN_PCT)
        for name, pct in sorted(noisy.items()):
            self.logger.warning("Model input %s is NULL for %.1f%% of %d customers", name, pct, total)
        broken = sorted(n for n, p in profile.items() if p >= NULL_FAIL_PCT)
        self.stats["feature_null_pct_max"] = max(profile.values()) if profile else 0.0
        if broken and fail and total:
            raise DataQualityError("model input(s) %s are NULL for every customer - upstream feature job broken?"
                                   % ", ".join(broken), rule_id="SCORING_FEATURE_NULLS",
                                   details={"features": broken})
        return profile

    # -- value ranges ---------------------------------------------------------------------------
    @staticmethod
    def catalogue_ranges(features):
        """``{feature: (min, max)}`` from the feature catalogue (inputs without a range omitted)."""
        try:
            from store_analytics.features.feature_definitions import get_feature_spec
        except ImportError:
            return {}
        ranges = collections.OrderedDict()
        for name in features:
            if is_derived(name):
                ranges[name] = (0.0, 1.0)
                continue
            try:
                spec = get_feature_spec(name)
            except KeyError:
                continue
            if spec.min_value is not None or spec.max_value is not None:
                ranges[name] = (spec.min_value, spec.max_value)
        return ranges

    def range_violations(self, frame, features, ranges=None):
        """``{feature: rows outside the catalogue range}`` (NULLs are not violations)."""
        from pyspark.sql import functions as F
        ranges = self.catalogue_ranges(features) if ranges is None else ranges
        checks = []
        for name, (low, high) in ranges.items():
            if name not in frame.columns:
                continue
            condition = F.lit(False)
            if low is not None:
                condition = condition | (F.col(name) < F.lit(float(low)))
            if high is not None:
                condition = condition | (F.col(name) > F.lit(float(high)))
            checks.append(F.sum(F.when(condition, 1).otherwise(0)).alias(name))
        if not checks:
            return {}
        row = frame.agg(*checks).collect()[0]
        return collections.OrderedDict((name, int(row[name] or 0)) for name in ranges if name in frame.columns
                                       and row[name])

    def clip_to_ranges(self, frame, features, ranges=None):
        """Clip inputs into their catalogue range (``models.defaults.clip_feature_ranges``).

        A handful of members with absurd values (staff cards, B2B accounts booked as members)
        otherwise land in the extreme tree leaves and dominate the CRITICAL band.
        """
        from pyspark.sql import functions as F
        ranges = self.catalogue_ranges(features) if ranges is None else ranges
        for name, (low, high) in ranges.items():
            if name not in frame.columns:
                continue
            column = F.col(name)
            if low is not None:
                column = F.when(column < F.lit(float(low)), F.lit(float(low))).otherwise(column)
            if high is not None:
                column = F.when(column > F.lit(float(high)), F.lit(float(high))).otherwise(column)
            frame = frame.withColumn(name, column)
        return frame

    # -- one stop -------------------------------------------------------------------------------
    def assemble(self, features, population=None, customers=None, check_nulls=True):
        """Scoring frame: keys, ``snapshot_dt`` and ``features`` as DOUBLE (in that order)."""
        features = list(features)
        frame = self.load_latest(features)
        frame = self.restrict_population(frame, population, customers)
        frame = self.add_derived(frame, features)
        frame = self.cast_features(frame.select(*(list(KEY_COLUMNS) + [SNAPSHOT_COLUMN] + features)), features)
        if check_nulls:
            self.check_nulls(frame, features)
            violations = self.range_violations(frame, features)
            for name, count in violations.items():
                self.logger.warning("Model input %s outside its catalogue range for %d customers", name, count)
            self.stats["feature_range_violations"] = sum(violations.values())
            if violations and self.config.get_bool("models.defaults.clip_feature_ranges", True):
                frame = self.clip_to_ranges(frame, features)
        self.logger.info("Assembled %d model inputs from snapshot %s (lag %s days)", len(features),
                         self.stats.get("feature_snapshot_dt"), self.stats.get("feature_lag_days"))
        return frame

    def assemble_for_models(self, bundles, population=None, customers=None):
        """One frame for several models (champion + challenger share inputs)."""
        features = union_features(bundle.features for bundle in bundles)
        return self.assemble(features, population=population, customers=customers), features


def snapshot_age_days(snapshot_dt, run_date):
    """Days between a feature snapshot and the run date (negative when in the future)."""
    snapshot = snapshot_dt if isinstance(snapshot_dt, datetime.date) else parse_date(str(snapshot_dt)[:10])
    return (parse_date(run_date) - snapshot).days
