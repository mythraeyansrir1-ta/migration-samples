"""
Post-processing shared by the customer scoring jobs.

* calibration of raw model outputs (Platt on the GBT margin, plain sigmoid, piecewise
  linear "isotonic" tables from older manifests),
* score bands (lower-bound tables from models.yaml, same semantics as
  ``business_rules.churn_risk_band``) both in Python and as Spark ``CASE`` expressions,
* ``top_drivers`` from per-feature contributions,
* propensity ranking by lift over base rate,
* score sanity checks before anything is written to ``customer_model_scores``.

The pure-Python functions run on executors inside UDFs, so they import nothing from
pyspark at module level.
"""
import collections
import logging
import math

from store_analytics.common.business_rules import churn_risk_band
from store_analytics.common.exceptions import DataQualityError

LOG = logging.getLogger(__name__)

SCORE_OUTPUT_COLUMNS = ("customer_sk", "loyalty_id", "model_name", "model_version", "score", "score_band",
                        "score_details", "top_drivers", "is_champion", "scored_ts", "load_ts",
                        "score_dt", "model_family")
DRIVER_DECIMALS = 6
SCORE_DECIMALS = 6
_EXP_LIMIT = 700.0


# ---------------------------------------------------------------------------------------
# calibration
# ---------------------------------------------------------------------------------------
def _is_missing(value):
    if value is None:
        return True
    try:
        return math.isnan(float(value))
    except (TypeError, ValueError):
        return True


def sigmoid(x):
    if _is_missing(x):
        return None
    x = max(-_EXP_LIMIT, min(_EXP_LIMIT, float(x)))
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    z = math.exp(x)
    return z / (1.0 + z)


def platt_calibrate(margin, a, b):
    """``P = 1 / (1 + exp(a*f + b))`` - Platt's parametrisation (a < 0 for a well-ordered model)."""
    if _is_missing(margin):
        return None
    z = max(-_EXP_LIMIT, min(_EXP_LIMIT, float(a) * float(margin) + float(b)))
    return 1.0 / (1.0 + math.exp(z))


def piecewise_calibrate(value, points):
    """Linear interpolation over ``[[x0, y0], [x1, y1], ...]`` (clamped at the ends)."""
    if _is_missing(value):
        return None
    pts = sorted((float(x), float(y)) for x, y in points)
    if not pts:
        raise ValueError("empty calibration table")
    v = float(value)
    if v <= pts[0][0]:
        return pts[0][1]
    if v >= pts[-1][0]:
        return pts[-1][1]
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x0 <= v <= x1:
            if x1 == x0:
                return y1
            return y0 + (y1 - y0) * (v - x0) / (x1 - x0)
    return pts[-1][1]


def calibrate(margin, calibration=None):
    """Probability for a raw margin according to a calibration block."""
    calibration = dict(calibration or {})
    method = str(calibration.get("method") or "sigmoid").lower()
    if method == "platt":
        return platt_calibrate(margin, calibration["a"], calibration["b"])
    if method in ("sigmoid", "logistic"):
        return sigmoid(margin)
    if method in ("isotonic", "piecewise"):
        return piecewise_calibrate(sigmoid(margin), calibration["points"])
    if method in ("none", "identity"):
        return None if _is_missing(margin) else float(margin)
    raise ValueError("unknown calibration method %r" % method)


# ---------------------------------------------------------------------------------------
# bands
# ---------------------------------------------------------------------------------------
def ordered_bands(bands):
    """``[(name, lower_bound)]`` sorted by lower bound."""
    if not bands:
        raise ValueError("no score bands configured")
    return sorted(((str(k), float(v)) for k, v in bands.items()), key=lambda item: item[1])


def assign_band(score, bands):
    return churn_risk_band(score, bands)


def band_expression(score_col, bands):
    """Spark Column with the band of ``score_col`` (NULL score -> NULL band)."""
    from pyspark.sql import functions as F
    ordered = ordered_bands(bands)
    column = F.col(score_col) if isinstance(score_col, str) else score_col
    expr = F.lit(ordered[0][0])
    for name, lower in ordered[1:]:
        expr = F.when(column >= F.lit(lower), F.lit(name)).otherwise(expr)
    return F.when(column.isNull(), F.lit(None).cast("string")).otherwise(expr)


def high_risk_share(band_counts, high_bands=("HIGH", "CRITICAL")):
    """Percent of scored customers in ``high_bands`` from ``{band: count}``."""
    total = sum(v for k, v in band_counts.items() if k is not None)
    if not total:
        return 0.0
    return round(100.0 * sum(band_counts.get(b, 0) for b in high_bands) / total, 4)


# ---------------------------------------------------------------------------------------
# drivers and ranking
# ---------------------------------------------------------------------------------------
def top_drivers(feature_names, contributions, n=5, min_abs=1e-9):
    """``[(feature, contribution)]`` of the ``n`` largest absolute contributions."""
    if n is None or n <= 0:
        return []
    pairs = [(name, float(c)) for name, c in zip(feature_names, contributions)
             if c is not None and abs(float(c)) > min_abs]
    pairs.sort(key=lambda item: (-abs(item[1]), item[0]))
    return [(name, round(value, DRIVER_DECIMALS)) for name, value in pairs[:n]]


def rank_propensities(probabilities, base_rates=None, ranking="p_over_base_rate"):
    """Rank classes for one customer.

    Returns ``[(class, probability, lift)]`` sorted by the ranking key.  With
    ``p_over_base_rate`` the lift is ``p / base_rate`` (classes without a base rate get
    lift = p); with ``probability`` classes are sorted by p and lift is still reported.
    """
    base_rates = base_rates or {}
    ranked = []
    for cls, p in probabilities.items():
        if _is_missing(p):
            continue
        base = base_rates.get(cls)
        lift = float(p) / float(base) if base else float(p)
        ranked.append((cls, float(p), lift))
    key_index = 2 if ranking == "p_over_base_rate" else 1
    # same order as the Spark job: sort_array(struct(key, p, lift, class), desc), so ties
    # resolve to the same department in both paths
    ranked.sort(key=lambda item: (item[key_index], item[1], item[2], item[0]), reverse=True)
    return ranked


def churn_score_details(margin, raw_probability, calibrated):
    details = collections.OrderedDict()
    if not _is_missing(margin):
        details["margin"] = round(float(margin), SCORE_DECIMALS)
    if not _is_missing(raw_probability):
        details["raw_probability"] = round(float(raw_probability), SCORE_DECIMALS)
    if not _is_missing(calibrated):
        details["calibrated_probability"] = round(float(calibrated), SCORE_DECIMALS)
    return details


# ---------------------------------------------------------------------------------------
# frame level
# ---------------------------------------------------------------------------------------
def add_output_columns(frame, model_name, model_version, model_family, is_champion, score_dt, scored_ts):
    """Literal columns of ``customer_model_scores`` that are the same for every row."""
    from pyspark.sql import functions as F
    return (frame
            .withColumn("model_name", F.lit(model_name))
            .withColumn("model_version", F.lit(model_version))
            .withColumn("is_champion", F.lit(bool(is_champion)))
            .withColumn("scored_ts", F.lit(scored_ts).cast("timestamp"))
            .withColumn("load_ts", F.current_timestamp())
            .withColumn("score_dt", F.lit(str(score_dt)))
            .withColumn("model_family", F.lit(model_family)))


def select_output(frame):
    """Columns in ``customer_model_scores`` order (write_table re-aligns by name anyway)."""
    missing = [c for c in SCORE_OUTPUT_COLUMNS if c not in frame.columns]
    if missing:
        raise DataQualityError("score frame lacks %s" % ", ".join(missing), rule_id="SCORING_OUTPUT_COLUMNS")
    return frame.select(*SCORE_OUTPUT_COLUMNS)


def score_summary(frame, score_col="score", band_col="score_band"):
    """Row count, NULL scores, mean/stddev/quantiles of the score and band counts."""
    from pyspark.sql import functions as F
    row = frame.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col(score_col).isNull(), 1).otherwise(0)).alias("null_scores"),
        F.avg(score_col).alias("mean"),
        F.stddev(score_col).alias("stddev"),
        F.min(score_col).alias("min"),
        F.max(score_col).alias("max"),
        F.expr("percentile_approx(%s, array(0.1, 0.5, 0.9), 1000)" % score_col).alias("quantiles"),
    ).collect()[0]
    summary = collections.OrderedDict()
    summary["rows"] = int(row["rows"] or 0)
    summary["null_scores"] = int(row["null_scores"] or 0)
    for key in ("mean", "stddev", "min", "max"):
        summary[key] = None if row[key] is None else round(float(row[key]), SCORE_DECIMALS)
    quantiles = row["quantiles"] or [None, None, None]
    summary["p10"], summary["p50"], summary["p90"] = [None if q is None else round(float(q), SCORE_DECIMALS)
                                                      for q in quantiles]
    bands = collections.OrderedDict()
    if band_col in frame.columns:
        for band_row in frame.groupBy(band_col).count().collect():
            bands[band_row[band_col]] = int(band_row["count"])
    summary["bands"] = bands
    return summary


def check_score_sanity(summary, expected_rows=None, max_null_pct=0.5, model_label="model"):
    """Raise DataQualityError on an empty, mostly NULL or degenerate score set; returns warnings."""
    warnings = []
    rows = summary.get("rows") or 0
    if rows == 0:
        raise DataQualityError("%s produced no scores" % model_label, rule_id="SCORING_EMPTY")
    null_pct = 100.0 * (summary.get("null_scores") or 0) / rows
    if null_pct > float(max_null_pct):
        raise DataQualityError("%s: %.2f%% of scores are NULL (max %.2f%%)" % (model_label, null_pct, max_null_pct),
                               rule_id="SCORING_NULL_SCORES", details={"null_pct": round(null_pct, 4)})
    if expected_rows is not None and expected_rows != rows:
        raise DataQualityError("%s scored %d rows for %d input customers" % (model_label, rows, expected_rows),
                               rule_id="SCORING_ROW_COUNT", details={"expected": expected_rows, "actual": rows})
    if summary.get("stddev") is not None and summary["stddev"] < 1e-6 and rows > 1:
        raise DataQualityError("%s: every customer received the same score %.6f" % (model_label, summary["mean"]),
                               rule_id="SCORING_CONSTANT")
    if summary.get("min") is not None and (summary["min"] < 0 or (summary.get("max") or 0) > 1):
        warnings.append("%s scores outside [0, 1]: min %s max %s" % (model_label, summary["min"], summary["max"]))
    return warnings


def compare_scores(champion, challenger, key="customer_sk"):
    """Agreement between champion and challenger frames (``score``, ``score_band`` per key)."""
    from pyspark.sql import functions as F
    joined = (champion.select(key, F.col("score").alias("s1"), F.col("score_band").alias("b1"))
              .join(challenger.select(key, F.col("score").alias("s2"), F.col("score_band").alias("b2")), key))
    row = joined.agg(
        F.count(F.lit(1)).alias("rows"),
        F.avg(F.abs(F.col("s1") - F.col("s2"))).alias("mean_abs_diff"),
        F.avg(F.when(F.col("b1") == F.col("b2"), 1.0).otherwise(0.0)).alias("band_agreement"),
        F.corr("s1", "s2").alias("pearson"),
    ).collect()[0]
    return collections.OrderedDict([
        ("paired_rows", int(row["rows"] or 0)),
        ("mean_abs_diff", None if row["mean_abs_diff"] is None else round(float(row["mean_abs_diff"]), 6)),
        ("band_agreement_pct", None if row["band_agreement"] is None
         else round(100.0 * float(row["band_agreement"]), 4)),
        ("pearson", None if row["pearson"] is None else round(float(row["pearson"]), 6)),
    ])


def flatten_summary(prefix, summary):
    """Metrics dict for the audit log: ``churn.champion.mean`` etc."""
    flat = collections.OrderedDict()
    for key, value in summary.items():
        if isinstance(value, dict):
            for sub, sub_value in value.items():
                flat["%s.%s.%s" % (prefix, key, sub)] = sub_value
        else:
            flat["%s.%s" % (prefix, key)] = value
    return flat
