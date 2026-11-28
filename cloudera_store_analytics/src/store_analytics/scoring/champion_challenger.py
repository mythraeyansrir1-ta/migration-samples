"""
Champion / challenger evaluation (``eval_champion_challenger``, weekly).

For the score dates whose outcome window has closed (``label_window_days`` = 90 before the
run date) the job pairs champion and challenger scores of the same customers from
``customer_model_scores``, attaches the churn label and compares the two versions:

* discrimination: AUC per score date (pure Python, :func:`auc_score`) and the mean gain,
  plus a paired bootstrap interval of the gain on the pooled rows,
* calibration: Brier score and expected calibration error,
* operations: share of customers in HIGH + CRITICAL under the configured bands.

Promotion rule (models.yaml): mean AUC gain >= ``min_auc_gain_for_promotion``, challenger
ECE not worse than the champion's by more than 0.005 and HIGH + CRITICAL within the
retention budget.  The verdict and all numbers are written as JSON to
``<model_root>/<model>/evaluations/<run_date>.json``; a promotion record is written only
when ``auto_promote`` is on for the model - otherwise the model review decides and changes
``champion_version`` in a release.

Labels
------
``ltv_history`` (default): ``churn_flag_next_90d`` of the customer's LTV snapshot for the
month of the score date.  ``sales_txn``: no purchase in ``(score_dt, score_dt + 90]`` in
``fact_sales_txn`` - exact, but scans 90 days of transactions per score date; the model
review notebook uses this one.
"""
import collections
import json
import logging
import math
import random

from store_analytics.common.business_rules import churn_risk_band
from store_analytics.common.date_utils import add_days, format_date, month_id, parse_date
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

LOG = logging.getLogger(__name__)

DEFAULT_MODEL = "churn_gbt"
DECISION_PROMOTE = "PROMOTE"
DECISION_KEEP = "KEEP_CHAMPION"
DECISION_INSUFFICIENT = "INSUFFICIENT_DATA"
ECE_TOLERANCE = 0.005
MIN_ROWS_PER_DATE = 200
BOOTSTRAP_RESAMPLES = 200


# ---------------------------------------------------------------------------------------
# metrics (pure Python - also imported by the modeling notebooks)
# ---------------------------------------------------------------------------------------
def _pairs(labels, scores):
    pairs = []
    for label, score in zip(labels, scores):
        if label is None or score is None:
            continue
        try:
            value = float(score)
        except (TypeError, ValueError):
            continue
        if math.isnan(value):
            continue
        pairs.append((1 if int(label) else 0, value))
    return pairs


def auc_score(labels, scores):
    """Area under the ROC curve via the Mann-Whitney U statistic (ties get average ranks).

    Rows with a missing label or score are ignored.  Raises ValueError when only one class
    is present.  Matches ``rank(method="average")`` based implementations to float precision.
    """
    pairs = _pairs(labels, scores)
    n_pos = sum(label for label, _ in pairs)
    n_neg = len(pairs) - n_pos
    if n_pos == 0 or n_neg == 0:
        raise ValueError("AUC needs both classes (positives=%d, negatives=%d)" % (n_pos, n_neg))
    order = sorted(range(len(pairs)), key=lambda i: pairs[i][1])
    rank_sum_pos = 0.0
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and pairs[order[j + 1]][1] == pairs[order[i]][1]:
            j += 1
        average_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            if pairs[order[k]][0] == 1:
                rank_sum_pos += average_rank
        i = j + 1
    return (rank_sum_pos - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)


def brier_score(labels, probabilities):
    pairs = _pairs(labels, probabilities)
    if not pairs:
        return None
    return sum((p - y) ** 2 for y, p in pairs) / len(pairs)


def expected_calibration_error(labels, probabilities, bins=10):
    """ECE over equal-frequency bins of the predicted probability."""
    pairs = sorted(_pairs(labels, probabilities), key=lambda item: item[1])
    if not pairs:
        return None
    n = len(pairs)
    total = 0.0
    for b in range(bins):
        chunk = pairs[b * n // bins:(b + 1) * n // bins]
        if not chunk:
            continue
        mean_p = sum(p for _, p in chunk) / len(chunk)
        mean_y = sum(y for y, _ in chunk) / float(len(chunk))
        total += abs(mean_p - mean_y) * len(chunk) / n
    return total


def ks_statistic(labels, scores):
    """Maximum distance between the score CDFs of positives and negatives."""
    pairs = sorted(_pairs(labels, scores), key=lambda item: item[1])
    n_pos = sum(y for y, _ in pairs)
    n_neg = len(pairs) - n_pos
    if not n_pos or not n_neg:
        return None
    cum_pos = cum_neg = 0
    best = 0.0
    for index, (label, score) in enumerate(pairs):
        if label:
            cum_pos += 1
        else:
            cum_neg += 1
        if index + 1 < len(pairs) and pairs[index + 1][1] == score:
            continue
        best = max(best, abs(cum_pos / float(n_pos) - cum_neg / float(n_neg)))
    return best


def top_decile_lift(labels, scores):
    pairs = sorted(_pairs(labels, scores), key=lambda item: -item[1])
    if not pairs:
        return None
    base = sum(y for y, _ in pairs) / float(len(pairs))
    top = pairs[:max(1, len(pairs) // 10)]
    return (sum(y for y, _ in top) / float(len(top))) / base if base else None


def band_shares(scores, bands):
    counts = collections.OrderedDict((name, 0) for name, _ in sorted(bands.items(), key=lambda kv: float(kv[1])))
    valid = 0
    for score in scores:
        band = churn_risk_band(score, bands)
        if band is not None:
            counts[band] += 1
            valid += 1
    return collections.OrderedDict((k, round(100.0 * v / valid, 4) if valid else 0.0) for k, v in counts.items())


def bootstrap_auc_gain(labels, champion, challenger, resamples=BOOTSTRAP_RESAMPLES, seed=2440):
    """Paired bootstrap (same customers for both models): ``(p2.5, p97.5)`` of the AUC gain."""
    rows = [(y, a, b) for y, a, b in zip(labels, champion, challenger) if y is not None and a is not None
            and b is not None]
    if len(rows) < 50:
        return None
    rng = random.Random(seed)
    gains = []
    for _ in range(resamples):
        sample = [rows[rng.randrange(len(rows))] for _ in range(len(rows))]
        ys = [r[0] for r in sample]
        try:
            gains.append(auc_score(ys, [r[2] for r in sample]) - auc_score(ys, [r[1] for r in sample]))
        except ValueError:
            continue
    if not gains:
        return None
    gains.sort()
    return gains[int(0.025 * (len(gains) - 1))], gains[int(0.975 * (len(gains) - 1))]


def evaluate_pairs(rows, bands, min_gain, max_high_risk_pct=None, min_rows_per_date=MIN_ROWS_PER_DATE):
    """Compare versions on ``rows`` = dicts with score_dt, label, s_champ, s_chall."""
    by_date = collections.OrderedDict()
    for row in sorted(rows, key=lambda r: r["score_dt"]):
        by_date.setdefault(row["score_dt"], []).append(row)
    per_date = []
    for score_dt, group in by_date.items():
        labels = [r["label"] for r in group]
        if len(group) < min_rows_per_date:
            continue
        try:
            champ_auc = auc_score(labels, [r["s_champ"] for r in group])
            chall_auc = auc_score(labels, [r["s_chall"] for r in group])
        except ValueError:
            continue
        per_date.append(collections.OrderedDict([
            ("score_dt", score_dt), ("rows", len(group)),
            ("churn_rate", round(sum(labels) / float(len(labels)), 6)),
            ("auc_champion", round(champ_auc, 6)), ("auc_challenger", round(chall_auc, 6)),
            ("gain", round(chall_auc - champ_auc, 6)),
        ]))
    report = collections.OrderedDict([("score_dates", per_date)])
    if not per_date:
        report["decision"] = DECISION_INSUFFICIENT
        report["reasons"] = ["no labelled score date with both classes and >= %d rows" % min_rows_per_date]
        return report
    labels = [r["label"] for r in rows]
    champ = [r["s_champ"] for r in rows]
    chall = [r["s_chall"] for r in rows]
    mean_gain = sum(d["gain"] for d in per_date) / len(per_date)
    calib = collections.OrderedDict([
        ("brier_champion", brier_score(labels, champ)), ("brier_challenger", brier_score(labels, chall)),
        ("ece_champion", expected_calibration_error(labels, champ)),
        ("ece_challenger", expected_calibration_error(labels, chall)),
        ("ks_champion", ks_statistic(labels, champ)), ("ks_challenger", ks_statistic(labels, chall)),
    ])
    shares = collections.OrderedDict([("champion", band_shares(champ, bands)), ("challenger", band_shares(chall, bands))])
    high_challenger = sum(v for k, v in shares["challenger"].items() if k in ("HIGH", "CRITICAL"))
    reasons = []
    if mean_gain < float(min_gain):
        reasons.append("mean AUC gain %.4f below %.4f" % (mean_gain, float(min_gain)))
    if calib["ece_challenger"] is not None and calib["ece_champion"] is not None \
            and calib["ece_challenger"] > calib["ece_champion"] + ECE_TOLERANCE:
        reasons.append("challenger ECE %.4f worse than champion %.4f" % (calib["ece_challenger"], calib["ece_champion"]))
    if max_high_risk_pct is not None and high_challenger > float(max_high_risk_pct):
        reasons.append("challenger HIGH+CRITICAL %.1f%% above budget %.1f%%" % (high_challenger, float(max_high_risk_pct)))
    report["mean_auc_gain"] = round(mean_gain, 6)
    report["gain_ci_95"] = bootstrap_auc_gain(labels, champ, chall)
    report["calibration"] = collections.OrderedDict((k, None if v is None else round(v, 6)) for k, v in calib.items())
    report["band_share_pct"] = shares
    report["challenger_high_risk_pct"] = round(high_challenger, 4)
    report["decision"] = DECISION_KEEP if reasons else DECISION_PROMOTE
    report["reasons"] = reasons
    return report


# ---------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------
class ChampionChallengerJob(SparkJob):
    """Weekly comparison of the churn champion and its shadow challenger on matured labels."""

    job_name = "eval_champion_challenger"
    pipeline = "customer_360"
    input_tables = (Tables.MART_CUSTOMER_MODEL_SCORES, Tables.FEAT_CUSTOMER_LTV_HISTORY, Tables.FACT_SALES_TXN)
    output_tables = ()
    output_paths = ("hdfs:/data/synthmart/models/churn_gbt/evaluations",)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ChampionChallengerJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.registry = None
        self.hdfs = None

    def _registry(self):
        if self.registry is None:
            from store_analytics.scoring.model_registry import ModelRegistry
            self.registry = ModelRegistry(self.config, hdfs_client=self.hdfs)
        return self.registry

    def _hdfs(self):
        if self.hdfs is None:
            from store_analytics.common.hdfs_utils import HdfsClient
            self.hdfs = HdfsClient(self.config, dry_run=self.dry_run)
        return self.hdfs

    def evaluation_setting(self, key, default=None):
        value = self.config.get("models.defaults.evaluation.%s" % key)
        return default if value is None else value

    def scored_dates(self, spec, latest_score_dt, lookback):
        """Score dates up to ``latest_score_dt`` holding both versions, newest ``lookback``."""
        from pyspark.sql import functions as F
        earliest = add_days(latest_score_dt, -7 * lookback * 2)
        frame = self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES,
                                "%s AND model_family = '%s'" % (
                                    self.partition_range_filter("score_dt", earliest, latest_score_dt), spec.family))
        rows = (frame.where(F.col("model_version").isin(spec.champion_version, spec.challenger_version))
                .groupBy("score_dt").agg(F.countDistinct("model_version").alias("versions")).collect())
        dates = sorted(str(r["score_dt"]) for r in rows if r["versions"] == 2)
        return dates[-lookback:]

    def paired_scores(self, spec, dates, modulus):
        from pyspark.sql import functions as F
        frame = self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES,
                                {"score_dt": dates, "model_family": spec.family})
        return (frame.where(F.col("model_version").isin(spec.champion_version, spec.challenger_version))
                .where((F.col("customer_sk") % modulus) == 0)
                .groupBy("score_dt", "customer_sk")
                .pivot("model_version", [spec.champion_version, spec.challenger_version]).agg(F.first("score"))
                .withColumnRenamed(spec.champion_version, "s_champ")
                .withColumnRenamed(spec.challenger_version, "s_chall")
                .where(F.col("s_champ").isNotNull() & F.col("s_chall").isNotNull()))

    def labels_from_ltv(self, scores, dates):
        from pyspark.sql import functions as F
        months = sorted(set(month_id(parse_date(d)) for d in dates))
        ltv = (self.read_table(Tables.FEAT_CUSTOMER_LTV_HISTORY, {"snapshot_month": months},
                               columns=["customer_sk", "churn_flag_next_90d", "snapshot_month"])
               .where(F.col("churn_flag_next_90d").isNotNull()))
        keyed = scores.withColumn("snapshot_month", F.substring(F.col("score_dt"), 1, 7))
        return (keyed.join(ltv, ["customer_sk", "snapshot_month"], "inner")
                .withColumn("label", F.col("churn_flag_next_90d").cast("int"))
                .drop("churn_flag_next_90d", "snapshot_month"))

    def labels_from_sales(self, scores, dates, window_days, modulus):
        from pyspark.sql import functions as F
        start, end = add_days(parse_date(dates[0]), 1), add_days(parse_date(dates[-1]), window_days)
        purchases = (self.read_table(Tables.FACT_SALES_TXN, self.partition_range_filter("sale_dt", start, end),
                                     columns=["customer_sk", "sale_dt", "is_return_txn"])
                     .where(~F.col("is_return_txn") & ((F.col("customer_sk") % modulus) == 0))
                     .select("customer_sk", "sale_dt").distinct())
        bought = (scores.select("score_dt", "customer_sk").join(purchases, "customer_sk")
                  .where((F.col("sale_dt") > F.col("score_dt"))
                         & (F.col("sale_dt") <= F.date_format(F.date_add(F.col("score_dt"), window_days),
                                                               "yyyy-MM-dd")))
                  .select("score_dt", "customer_sk").distinct().withColumn("bought", F.lit(1)))
        return (scores.join(bought, ["score_dt", "customer_sk"], "left")
                .withColumn("label", F.when(F.col("bought").isNull(), 1).otherwise(0)).drop("bought"))

    def write_report(self, model_name, report):
        target = "%s/%s.json" % (self._registry().evaluation_dir(model_name), self.run_date_str)
        self._hdfs().write_text(target, json.dumps(report, indent=2, sort_keys=True, default=str))
        return target

    def execute(self):
        model_name = self.param("model_name", DEFAULT_MODEL)
        registry = self._registry()
        spec = registry.get_model(model_name)
        if not spec.has_challenger:
            return self.skip("%s has no challenger configured" % model_name)
        window = int(self.evaluation_setting("label_window_days", 90))
        lookback = int(self.evaluation_setting("lookback_score_dates", 6))
        modulus = int(self.param("sample_modulus", self.evaluation_setting("sample_modulus", 64), cast=int))
        max_rows = int(self.evaluation_setting("max_eval_rows", 2000000))
        label_source = self.param("label_source", spec.get("label_source", "ltv_history"))
        latest_score_dt = add_days(self.run_date, -window)

        dates = self.scored_dates(spec, latest_score_dt, lookback)
        report = collections.OrderedDict([
            ("model_name", model_name), ("champion_version", spec.champion_version),
            ("challenger_version", spec.challenger_version), ("run_date", self.run_date_str),
            ("label_source", label_source), ("label_window_days", window), ("sample_modulus", modulus),
            ("min_auc_gain_for_promotion", spec.min_auc_gain_for_promotion),
        ])
        if not dates:
            report.update(decision=DECISION_INSUFFICIENT, reasons=["no paired score dates on or before %s"
                                                                  % format_date(latest_score_dt)], score_dates=[])
        else:
            scores = self.paired_scores(spec, dates, modulus)
            if label_source == "sales_txn":
                labelled = self.labels_from_sales(scores, dates, window, modulus)
            else:
                labelled = self.labels_from_ltv(scores, dates)
            total = labelled.count()
            if total > max_rows:
                labelled = labelled.sample(False, float(max_rows) / total, seed=2440)
            rows = [dict(score_dt=str(r["score_dt"]), label=int(r["label"]), s_champ=float(r["s_champ"]),
                         s_chall=float(r["s_chall"]))
                    for r in labelled.select("score_dt", "label", "s_champ", "s_chall").collect()]
            report["paired_rows"] = len(rows)
            report.update(evaluate_pairs(rows, spec.score_bands, spec.min_auc_gain_for_promotion or 0.0,
                                         spec.get("max_high_risk_pct")))
        target = self.write_report(model_name, report)
        promoted = False
        if report["decision"] == DECISION_PROMOTE and spec.get("auto_promote", False):
            registry.write_promotion_record(model_name, {
                "from_version": spec.champion_version, "to_version": spec.challenger_version,
                "mean_auc_gain": report.get("mean_auc_gain"), "evaluation": target,
                "action_required": "set champion_version in config/models.yaml and release"}, self.run_date_str)
            promoted = True
        self.logger.info("Champion/challenger verdict for %s: %s %s", model_name, report["decision"],
                         "; ".join(report.get("reasons") or []))
        metrics = collections.OrderedDict([
            ("decision", report["decision"]), ("score_dates", len(report.get("score_dates") or [])),
            ("paired_rows", report.get("paired_rows", 0)), ("mean_auc_gain", report.get("mean_auc_gain")),
            ("evaluation_file", target), ("promotion_record_written", promoted),
        ])
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(ChampionChallengerJob.main())
