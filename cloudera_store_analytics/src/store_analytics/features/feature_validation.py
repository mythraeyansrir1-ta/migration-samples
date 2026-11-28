"""
Feature frame validation and distribution drift.

``validate_feature_frame(df, specs)`` checks a freshly built feature frame against the
catalogue in features/feature_definitions.py *before* it is written: null ratios, numeric
ranges, accepted values and (optionally) duplicate keys, all in one aggregation pass.  The
FeatureJob template logs the report, adds it to the partition metadata and fails the run
when ``features.validation_mode`` is ``fail`` and an ERROR issue was found.

``population_stability_index(expected, actual, bins=10)`` is the PSI used by
monitoring/model_drift_monitor.py and the drift notebooks: quantile bins taken from the
reference sample, ``sum((a - e) * ln(a / e))`` with empty bins floored at 1e-4.
Rule of thumb (Risk team, 2020): < 0.10 stable, < 0.25 moderate shift, otherwise significant.
"""
import collections
import logging
import math

from store_analytics.common.exceptions import DataQualityError

LOG = logging.getLogger(__name__)

PSI_EPSILON = 1e-4
PSI_STABLE_MAX = 0.10
PSI_MODERATE_MAX = 0.25

SEVERITY_ERROR = "ERROR"
SEVERITY_WARN = "WARN"

ValidationIssue = collections.namedtuple("ValidationIssue", "feature check severity observed threshold message")


# ---------------------------------------------------------------------------------------
# population stability index
# ---------------------------------------------------------------------------------------
def _clean_values(values):
    cleaned = []
    for value in values if values is not None else []:
        if value is None:
            continue
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if math.isnan(number) or math.isinf(number):
            continue
        cleaned.append(number)
    return cleaned


def _quantile(sorted_values, q):
    """Linear interpolation quantile (numpy's default) of an ascending list."""
    if not sorted_values:
        raise ValueError("quantile of an empty sample")
    position = (len(sorted_values) - 1) * q
    lower = int(math.floor(position))
    upper = int(math.ceil(position))
    if lower == upper:
        return sorted_values[lower]
    weight = position - lower
    return sorted_values[lower] * (1.0 - weight) + sorted_values[upper] * weight


def quantile_bin_edges(reference, bins=10):
    """Inner cut points (ascending, de-duplicated) splitting ``reference`` into ``bins`` quantiles."""
    values = sorted(_clean_values(reference))
    if not values:
        return []
    edges = []
    for i in range(1, int(bins)):
        edge = _quantile(values, float(i) / bins)
        if not edges or edge > edges[-1]:
            edges.append(edge)
    return edges


def _bucket_index(value, edges):
    # bisect_right semantics: a value equal to an edge goes to the upper bin
    low, high = 0, len(edges)
    while low < high:
        mid = (low + high) // 2
        if value < edges[mid]:
            high = mid
        else:
            low = mid + 1
    return low


def bin_proportions(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[_bucket_index(value, edges)] += 1
    total = float(sum(counts))
    if not total:
        return [0.0] * len(counts)
    return [c / total for c in counts]


def psi_from_proportions(expected_props, actual_props, epsilon=PSI_EPSILON):
    if len(expected_props) != len(actual_props):
        raise ValueError("expected and actual must have the same number of bins")
    psi = 0.0
    for e, a in zip(expected_props, actual_props):
        e = max(float(e), epsilon)
        a = max(float(a), epsilon)
        psi += (a - e) * math.log(a / e)
    return psi


def population_stability_index(expected, actual, bins=10):
    """PSI of ``actual`` against the reference sample ``expected``.

    Accepts lists, tuples, numpy arrays or pandas Series; None/NaN values are ignored.
    A constant reference uses three bins (below / equal / above the value).  Returns
    ``nan`` when either sample is empty.
    """
    if int(bins) < 2:
        raise ValueError("bins must be >= 2")
    reference = _clean_values(expected)
    current = _clean_values(actual)
    if not reference or not current:
        LOG.warning("PSI on an empty sample (expected=%d, actual=%d values)", len(reference), len(current))
        return float("nan")
    if min(reference) == max(reference):
        # constant reference (a flag that never fired): below / equal / above the value
        value = reference[0]

        def split(sample):
            total = float(len(sample))
            return [sum(1 for v in sample if v < value) / total, sum(1 for v in sample if v == value) / total,
                    sum(1 for v in sample if v > value) / total]
        return psi_from_proportions(split(reference), split(current))
    edges = quantile_bin_edges(reference, bins)
    return psi_from_proportions(bin_proportions(reference, edges), bin_proportions(current, edges))


def categorical_psi(expected_counts, actual_counts, epsilon=PSI_EPSILON):
    """PSI over category counts (``{category: count}``), e.g. rfm_segment or score_band mixes."""
    categories = sorted(set(expected_counts or {}) | set(actual_counts or {}), key=str)
    if not categories:
        return float("nan")
    e_total = float(sum((expected_counts or {}).values())) or 1.0
    a_total = float(sum((actual_counts or {}).values())) or 1.0
    expected = [(expected_counts or {}).get(c, 0) / e_total for c in categories]
    actual = [(actual_counts or {}).get(c, 0) / a_total for c in categories]
    return psi_from_proportions(expected, actual, epsilon)


def psi_band(psi):
    """``STABLE`` / ``MODERATE`` / ``SIGNIFICANT`` (``None`` for NaN)."""
    if psi is None or (isinstance(psi, float) and math.isnan(psi)):
        return None
    if psi < PSI_STABLE_MAX:
        return "STABLE"
    if psi < PSI_MODERATE_MAX:
        return "MODERATE"
    return "SIGNIFICANT"


def spark_column_psi(reference_df, current_df, column, bins=10, relative_error=0.001):
    """PSI of one numeric column between two Spark frames without collecting the rows.

    Cut points come from ``approxQuantile`` on the reference; both frames are bucketed with
    a CASE expression and only the bin counts reach the driver.
    """
    from pyspark.sql import functions as F
    probabilities = [float(i) / bins for i in range(1, int(bins))]
    raw_edges = reference_df.where(F.col(column).isNotNull()).approxQuantile(column, probabilities, relative_error)
    edges = []
    for edge in raw_edges:
        if not edges or edge > edges[-1]:
            edges.append(float(edge))
    if not edges:
        return float("nan")

    def proportions(frame):
        bucket = F.lit(len(edges))
        for index in range(len(edges) - 1, -1, -1):
            bucket = F.when(F.col(column) < F.lit(edges[index]), F.lit(index)).otherwise(bucket)
        counts = dict((row["b"], row["n"]) for row in
                      frame.where(F.col(column).isNotNull()).groupBy(bucket.alias("b")).agg(F.count("*").alias("n"))
                      .collect())
        total = float(sum(counts.values()))
        return [counts.get(i, 0) / total if total else 0.0 for i in range(len(edges) + 1)]

    return psi_from_proportions(proportions(reference_df), proportions(current_df))


# ---------------------------------------------------------------------------------------
# frame validation
# ---------------------------------------------------------------------------------------
class FeatureValidationReport(object):
    """Outcome of :func:`validate_feature_frame`."""

    def __init__(self, table=None, row_count=0, issues=None, profile=None):
        self.table = table
        self.row_count = int(row_count or 0)
        self.issues = list(issues or [])
        self.profile = profile or {}

    @property
    def errors(self):
        return [i for i in self.issues if i.severity == SEVERITY_ERROR]

    @property
    def warnings(self):
        return [i for i in self.issues if i.severity == SEVERITY_WARN]

    @property
    def has_errors(self):
        return bool(self.errors)

    def summary(self):
        return collections.OrderedDict([
            ("table", self.table),
            ("row_count", self.row_count),
            ("errors", len(self.errors)),
            ("warnings", len(self.warnings)),
            ("issues", ["%s:%s:%s" % (i.severity, i.feature, i.check) for i in self.issues]),
        ])

    def to_metrics(self, prefix="validation"):
        return collections.OrderedDict([
            ("%s.rows" % prefix, self.row_count),
            ("%s.errors" % prefix, len(self.errors)),
            ("%s.warnings" % prefix, len(self.warnings)),
        ])

    def log(self, logger=None):
        logger = logger or LOG
        logger.info("Feature validation %s: %d rows, %d error(s), %d warning(s)", self.table or "-",
                    self.row_count, len(self.errors), len(self.warnings))
        for issue in self.issues:
            level = logging.ERROR if issue.severity == SEVERITY_ERROR else logging.WARNING
            logger.log(level, "  [%s] %s %s: %s", issue.severity, issue.feature, issue.check, issue.message)

    def raise_for_errors(self):
        if self.has_errors:
            first = self.errors[0]
            raise DataQualityError("feature validation failed for %s: %s" % (self.table, first.message),
                                   rule_id="FEATURE_%s" % first.check.upper(),
                                   details={"issues": [i._asdict() for i in self.errors]})
        return self

    def __repr__(self):
        return "<FeatureValidationReport %s rows=%d errors=%d warnings=%d>" % (
            self.table, self.row_count, len(self.errors), len(self.warnings))


def _spec_get(spec, name, default=None):
    if isinstance(spec, dict):
        return spec.get(name, default)
    return getattr(spec, name, default)


_NUMERIC_PREFIXES = ("int", "bigint", "smallint", "tinyint", "double", "float", "decimal")


def _is_numeric_type(type_text):
    return str(type_text or "").lower().startswith(_NUMERIC_PREFIXES)


def profile_aggregations(columns, numeric_columns):
    """Aggregate expressions (one pass) for null counts and min/max/mean of the columns."""
    from pyspark.sql import functions as F
    exprs = [F.count(F.lit(1)).alias("__rows")]
    for name in columns:
        exprs.append(F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias("%s__nulls" % name))
    for name in numeric_columns:
        value = F.col(name).cast("double")
        exprs.extend([F.min(value).alias("%s__min" % name), F.max(value).alias("%s__max" % name),
                      F.avg(value).alias("%s__mean" % name)])
    return exprs


def validate_feature_frame(df, specs, table=None, key_cols=None, check_duplicates=False):
    """Validate ``df`` against feature specs (FeatureSpec tuples or dicts).

    Checks per spec present in ``df``: missing column (ERROR), null ratio above
    ``max_null_pct`` (WARN, ERROR when the spec is not nullable), values outside
    ``min_value``/``max_value`` (ERROR) and values outside ``allowed_values`` (ERROR).
    Duplicate keys are checked only with ``check_duplicates`` (costs an extra shuffle).
    """
    from pyspark.sql import functions as F

    specs = list(specs or [])
    issues = []
    present = [s for s in specs if _spec_get(s, "name") in df.columns]
    for spec in specs:
        if _spec_get(spec, "name") not in df.columns:
            issues.append(ValidationIssue(_spec_get(spec, "name"), "missing_column", SEVERITY_ERROR, None, None,
                                          "column not produced by the job"))
    names = [_spec_get(s, "name") for s in present]
    numeric = [_spec_get(s, "name") for s in present if _is_numeric_type(_spec_get(s, "data_type"))]

    range_exprs = []
    for spec in present:
        name = _spec_get(spec, "name")
        low, high = _spec_get(spec, "min_value"), _spec_get(spec, "max_value")
        allowed = _spec_get(spec, "allowed_values")
        if low is not None or high is not None:
            value = F.col(name).cast("double")
            bad = F.lit(False)
            if low is not None:
                bad = bad | (value < F.lit(float(low)))
            if high is not None:
                bad = bad | (value > F.lit(float(high)))
            range_exprs.append(F.sum(F.when(bad, 1).otherwise(0)).alias("%s__out_of_range" % name))
        if allowed:
            range_exprs.append(F.sum(F.when(F.col(name).isNotNull() & ~F.col(name).isin(list(allowed)), 1)
                                     .otherwise(0)).alias("%s__not_allowed" % name))

    row = df.agg(*(profile_aggregations(names, numeric) + range_exprs)).collect()[0].asDict()
    rows = int(row.get("__rows") or 0)
    profile = collections.OrderedDict()
    for spec in present:
        name = _spec_get(spec, "name")
        nulls = int(row.get("%s__nulls" % name) or 0)
        null_pct = 100.0 * nulls / rows if rows else 0.0
        entry = collections.OrderedDict([("nulls", nulls), ("null_pct", round(null_pct, 4))])
        if name in numeric:
            entry.update([("min", row.get("%s__min" % name)), ("max", row.get("%s__max" % name)),
                          ("mean", row.get("%s__mean" % name))])
        profile[name] = entry

        max_null_pct = _spec_get(spec, "max_null_pct")
        nullable = _spec_get(spec, "nullable", True)
        if not nullable and nulls:
            issues.append(ValidationIssue(name, "not_null", SEVERITY_ERROR, nulls, 0,
                                          "%d NULL value(s) in a non-nullable feature" % nulls))
        elif max_null_pct is not None and null_pct > float(max_null_pct):
            issues.append(ValidationIssue(name, "null_ratio", SEVERITY_WARN, round(null_pct, 4), max_null_pct,
                                          "%.2f%% NULL exceeds %.2f%%" % (null_pct, float(max_null_pct))))
        out_of_range = int(row.get("%s__out_of_range" % name) or 0)
        if out_of_range:
            issues.append(ValidationIssue(name, "range", SEVERITY_ERROR, out_of_range,
                                          [_spec_get(spec, "min_value"), _spec_get(spec, "max_value")],
                                          "%d value(s) outside [%s, %s]" % (out_of_range, _spec_get(spec, "min_value"),
                                                                            _spec_get(spec, "max_value"))))
        not_allowed = int(row.get("%s__not_allowed" % name) or 0)
        if not_allowed:
            issues.append(ValidationIssue(name, "accepted_values", SEVERITY_ERROR, not_allowed,
                                          list(_spec_get(spec, "allowed_values")),
                                          "%d value(s) not in the accepted list" % not_allowed))

    if check_duplicates and key_cols:
        duplicates = (df.groupBy(*key_cols).count().where(F.col("count") > 1)
                      .agg(F.count(F.lit(1)).alias("n")).collect()[0]["n"])
        if duplicates:
            issues.append(ValidationIssue(",".join(key_cols), "unique_key", SEVERITY_ERROR, duplicates, 0,
                                          "%d duplicated key(s)" % duplicates))
    if rows == 0:
        issues.append(ValidationIssue("*", "row_count", SEVERITY_WARN, 0, 1, "feature frame is empty"))
    return FeatureValidationReport(table=table, row_count=rows, issues=issues, profile=profile)


def compare_profiles(reference, current, max_mean_shift_pct=25.0, max_null_shift_pct=5.0):
    """Mean / null-ratio shifts between two ``FeatureValidationReport.profile`` dicts.

    Used to catch silent breaks (a join that stopped matching nulls half a column) between
    consecutive partitions.  Returns a list of WARN ValidationIssues.
    """
    issues = []
    for name, cur in (current or {}).items():
        ref = (reference or {}).get(name)
        if not ref:
            continue
        null_shift = abs(float(cur.get("null_pct") or 0) - float(ref.get("null_pct") or 0))
        if null_shift > max_null_shift_pct:
            issues.append(ValidationIssue(name, "null_shift", SEVERITY_WARN, round(null_shift, 4), max_null_shift_pct,
                                          "NULL ratio moved by %.2f points" % null_shift))
        ref_mean, cur_mean = ref.get("mean"), cur.get("mean")
        if ref_mean in (None, 0) or cur_mean is None:
            continue
        shift = 100.0 * abs(float(cur_mean) - float(ref_mean)) / abs(float(ref_mean))
        if shift > max_mean_shift_pct:
            issues.append(ValidationIssue(name, "mean_shift", SEVERITY_WARN, round(shift, 4), max_mean_shift_pct,
                                          "mean moved by %.1f%% (%.4g -> %.4g)" % (shift, ref_mean, cur_mean)))
    return issues
