"""
Model and feature drift monitoring (job ``dq_model_drift``).

For every scoring model of the monitored families (default churn and propensity, see
config/models.yaml) the job compares today's scores in ``synth_mart.customer_model_scores``
with the scores of ``baseline_days`` ago (default 28, same weekday):

* ``score_psi``   population stability index of the champion score distribution
                  (features.feature_validation.population_stability_index, decile bins);
* ``band_mix``    categorical PSI of the LOW / MEDIUM / HIGH / CRITICAL band shares;
* ``volume``      number of scored customers (a drop usually means a feature join lost rows).

and the input features of each model that live in the daily feature tables
(``customer_rfm_daily``, ``customer_behavior_features``): PSI and NULL-rate change against the
baseline snapshot.  The weekly demand forecast is checked the same way when the run date has
a forecast run.

PSI below ``psi_warn`` (0.10) is stable, up to ``psi_fail`` (0.25) a WARN, above it a failure
with severity ``models.<name>.drift_severity`` (default CRITICAL for scores, WARN for
features).  Results go to ``synth_audit.dq_check_results`` (rule_type MODEL_DRIFT) and feed the
model drift review notebook; the modelling team gets an e-mail when anything drifts.
"""
import math
from collections import OrderedDict

from store_analytics.common.constants import DQ_FAIL, DQ_PASS, DQ_WARN
from store_analytics.common.date_utils import add_days, format_date
from store_analytics.common.dq_framework import DqResult, results_to_dataframe, summarize
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables

RULE_TYPE = "MODEL_DRIFT"
DEFAULT_FAMILIES = ("churn", "propensity")
PSI_WARN = 0.10
PSI_FAIL = 0.25
VOLUME_DROP_PCT = 20.0
NULL_RATE_CHANGE_PTS = 5.0
DEFAULT_SAMPLE_SIZE = 200000
SAMPLE_SEED = 17
FEATURE_TABLES = (Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR)
_NUMERIC_TYPES = ("int", "bigint", "smallint", "tinyint", "double", "float")


def _is_numeric(dtype):
    return dtype in _NUMERIC_TYPES or dtype.startswith("decimal")


def psi_status(psi, warn=PSI_WARN, fail=PSI_FAIL):
    """``"PASS"`` / ``"WARN"`` / ``"FAIL"`` for a PSI value (NaN counts as WARN: no data)."""
    if psi is None or (isinstance(psi, float) and math.isnan(psi)):
        return DQ_WARN
    if psi >= fail:
        return DQ_FAIL
    if psi >= warn:
        return DQ_WARN
    return DQ_PASS


def _drift_result(rule_id, table, column, outcome, fail_severity, observed, threshold, details, total=None):
    if outcome == DQ_FAIL:
        severity = fail_severity
        status = DQ_FAIL if fail_severity == "CRITICAL" else DQ_WARN
    elif outcome == DQ_WARN:
        severity, status = "WARN", DQ_WARN
    else:
        severity, status = "WARN", DQ_PASS
    if observed is not None and isinstance(observed, float) and math.isnan(observed):
        observed = None
    clean = OrderedDict((k, str(v)) for k, v in details.items() if v is not None)
    return DqResult(rule_id, RULE_TYPE, table, column, severity, status,
                    None if observed is None else round(float(observed), 6), threshold, None, total, [], clean)


def sample_values(df, column, sample_size, total=None):
    """Up to ~``sample_size`` non-NULL values of ``column`` as floats (deterministic sample)."""
    from pyspark.sql import functions as F

    values = df.select(F.col(column).cast("double").alias("v")).where(F.col("v").isNotNull())
    total = values.count() if total is None else total
    if total > sample_size:
        values = values.sample(False, min(1.0, sample_size * 1.1 / total), seed=SAMPLE_SEED)
    return [row["v"] for row in values.collect()]


class ModelDriftMonitorJob(SparkJob):
    """Detect score and feature drift of the production models."""

    job_name = "dq_model_drift"
    pipeline = "data_quality"
    input_tables = (Tables.MART_CUSTOMER_MODEL_SCORES, Tables.FEAT_CUSTOMER_RFM_DAILY, Tables.FEAT_CUSTOMER_BEHAVIOR,
                    Tables.MART_DEMAND_FORECAST)
    output_tables = (Tables.AUDIT_DQ_CHECK_RESULTS,)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ModelDriftMonitorJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.results = []
        self._registry = None

    # ------------------------------------------------------------------------------------
    # settings
    # ------------------------------------------------------------------------------------
    @property
    def registry(self):
        if self._registry is None:
            from store_analytics.scoring.model_registry import ModelRegistry
            self._registry = ModelRegistry(self.config)
        return self._registry

    @property
    def baseline_date(self):
        return add_days(self.run_date, -self.param("baseline_days", 28, cast=int))

    def thresholds(self):
        return (self.param("psi_warn", PSI_WARN, cast=float), self.param("psi_fail", PSI_FAIL, cast=float))

    def models(self):
        families = self.param("families", cast=list) or list(DEFAULT_FAMILIES)
        models = []
        for family in families:
            models.extend(self.registry.models_for_family(family))
        wanted = self.param("models", cast=list)
        if wanted:
            models = [m for m in models if m.name in wanted]
        return models

    @staticmethod
    def drift_severity(spec, default="CRITICAL"):
        return str(spec.get("drift_severity", default) or default).upper()

    # ------------------------------------------------------------------------------------
    # score drift
    # ------------------------------------------------------------------------------------
    def scores(self, spec, score_dt):
        from pyspark.sql import functions as F

        frame = self.read_table(Tables.MART_CUSTOMER_MODEL_SCORES,
                                {"score_dt": format_date(score_dt), "model_family": spec.family})
        frame = frame.where(F.col("model_name") == spec.name)
        if spec.champion_version:
            frame = frame.where(F.col("model_version") == spec.champion_version)
        return frame

    def check_scores(self, spec):
        from pyspark.sql import functions as F
        from store_analytics.features.feature_validation import categorical_psi, population_stability_index

        warn, fail = self.thresholds()
        sample_size = self.param("sample_size", DEFAULT_SAMPLE_SIZE, cast=int)
        current = self.persist(self.scores(spec, self.run_date))
        baseline = self.persist(self.scores(spec, self.baseline_date))
        current_n, baseline_n = current.count(), baseline.count()
        table = Tables.MART_CUSTOMER_MODEL_SCORES
        base = "model_drift.%s" % spec.name
        common = OrderedDict([("model_version", spec.champion_version),
                              ("baseline_score_dt", format_date(self.baseline_date))])
        results = []
        if not current_n or not baseline_n:
            details = OrderedDict(common)
            details["reason"] = "no scores for %s" % ("the run date" if not current_n else "the baseline date")
            results.append(_drift_result(base + ".score_psi", table, "score", DQ_WARN, "WARN", None, fail, details,
                                         current_n))
            return results

        psi = population_stability_index(sample_values(baseline, "score", sample_size, baseline_n),
                                         sample_values(current, "score", sample_size, current_n), bins=10)
        details = OrderedDict(common)
        details.update([("current_rows", current_n), ("baseline_rows", baseline_n)])
        results.append(_drift_result(base + ".score_psi", table, "score", psi_status(psi, warn, fail),
                                     self.drift_severity(spec), psi, fail, details, current_n))

        def band_counts(frame):
            return dict((row["score_band"], int(row["n"])) for row in
                        frame.groupBy("score_band").agg(F.count(F.lit(1)).alias("n")).collect())
        cur_bands, base_bands = band_counts(current), band_counts(baseline)
        band_psi = categorical_psi(base_bands, cur_bands)
        band_details = OrderedDict(common)
        band_details["current_bands"] = ",".join("%s=%d" % kv for kv in sorted(cur_bands.items(), key=str))
        band_details["baseline_bands"] = ",".join("%s=%d" % kv for kv in sorted(base_bands.items(), key=str))
        results.append(_drift_result(base + ".band_mix", table, "score_band", psi_status(band_psi, warn, fail), "WARN",
                                     band_psi, fail, band_details, current_n))

        change_pct = 100.0 * (current_n - baseline_n) / baseline_n
        volume_limit = self.param("volume_drop_pct", VOLUME_DROP_PCT, cast=float)
        outcome = DQ_FAIL if change_pct <= -volume_limit else (DQ_WARN if change_pct <= -volume_limit / 2 else DQ_PASS)
        results.append(_drift_result(base + ".volume", table, "customer_sk", outcome, "WARN", round(change_pct, 4),
                                     -volume_limit, OrderedDict([("current_rows", current_n),
                                                                 ("baseline_rows", baseline_n)]), current_n))
        return results

    # ------------------------------------------------------------------------------------
    # feature drift
    # ------------------------------------------------------------------------------------
    def check_features(self, models):
        from pyspark.sql import functions as F
        from store_analytics.features.feature_validation import population_stability_index

        warn, fail = self.thresholds()
        sample_size = self.param("sample_size", DEFAULT_SAMPLE_SIZE, cast=int)
        wanted = OrderedDict()
        for spec in models:
            for feature in spec.features:
                wanted.setdefault(feature, []).append(spec.name)
        results = []
        for table in FEATURE_TABLES:
            current = self.read_table(table, ("snapshot_dt", self.run_date_str))
            numeric = [name for name, dtype in current.dtypes if _is_numeric(dtype)]
            features = [f for f in wanted if f in numeric and not f.endswith("_sk")]
            if not features:
                continue
            baseline = self.read_table(table, ("snapshot_dt", format_date(self.baseline_date)))
            current, baseline = self.persist(current), self.persist(baseline)
            current_n, baseline_n = current.count(), baseline.count()
            null_aggs = [F.sum(F.when(F.col(f).isNull(), 1).otherwise(0)).alias(f) for f in features]
            cur_nulls = current.agg(*null_aggs).collect()[0].asDict() if current_n else {}
            base_nulls = baseline.agg(*null_aggs).collect()[0].asDict() if baseline_n else {}
            for feature in features:
                rule_id = "feature_drift.%s" % feature
                details = OrderedDict([("models", ",".join(wanted[feature])),
                                       ("baseline_snapshot_dt", format_date(self.baseline_date))])
                if not current_n or not baseline_n:
                    details["reason"] = "snapshot missing"
                    results.append(_drift_result(rule_id, table, feature, DQ_WARN, "WARN", None, fail, details))
                    continue
                psi = population_stability_index(sample_values(baseline, feature, sample_size),
                                                 sample_values(current, feature, sample_size), bins=10)
                cur_rate = 100.0 * (cur_nulls.get(feature) or 0) / current_n
                base_rate = 100.0 * (base_nulls.get(feature) or 0) / baseline_n
                details.update([("null_pct", round(cur_rate, 3)), ("baseline_null_pct", round(base_rate, 3))])
                outcome = psi_status(psi, warn, fail)
                if abs(cur_rate - base_rate) >= NULL_RATE_CHANGE_PTS and outcome == DQ_PASS:
                    outcome = DQ_WARN
                    details["note"] = "NULL rate moved %.1f points" % (cur_rate - base_rate)
                results.append(_drift_result(rule_id, table, feature, outcome, "WARN", psi, fail, details, current_n))
        return results

    def check_forecast(self):
        """Forecast distribution of today's run against the run ``baseline_days`` earlier."""
        from store_analytics.features.feature_validation import population_stability_index

        warn, fail = self.thresholds()
        current = self.read_table(Tables.MART_DEMAND_FORECAST, ("forecast_run_dt", self.run_date_str))
        if not current.take(1):
            return []
        baseline = self.read_table(Tables.MART_DEMAND_FORECAST, ("forecast_run_dt", format_date(self.baseline_date)))
        horizon1 = "horizon_week = 1"
        cur_values = sample_values(current.where(horizon1), "forecast_units", DEFAULT_SAMPLE_SIZE)
        base_values = sample_values(baseline.where(horizon1), "forecast_units", DEFAULT_SAMPLE_SIZE)
        psi = population_stability_index(base_values, cur_values, bins=10) if base_values else float("nan")
        return [_drift_result("model_drift.demand_forecast.units_psi", Tables.MART_DEMAND_FORECAST, "forecast_units",
                              psi_status(psi, warn, fail), "WARN", psi, fail,
                              OrderedDict([("current_rows", len(cur_values)), ("baseline_rows", len(base_values))]),
                              len(cur_values))]

    # ------------------------------------------------------------------------------------
    # job
    # ------------------------------------------------------------------------------------
    def execute(self):
        models = self.models()
        if not models:
            return self.skip("no models configured for families %s" % (self.param("families") or "churn,propensity"))
        results = []
        for spec in models:
            results.extend(self.check_scores(spec))
        if self.param("check_features", default=True, cast=bool):
            results.extend(self.check_features(models))
        if self.param("check_forecast", default=True, cast=bool):
            results.extend(self.check_forecast())
        self.results = results
        self.write_table(results_to_dataframe(self.spark, results, self.run_id, self.run_date),
                         Tables.AUDIT_DQ_CHECK_RESULTS, mode="append")
        drifted = [r for r in results if r.status != DQ_PASS]
        if drifted and self.param("notify", default=True, cast=bool):
            self.notify(drifted)
        summary = summarize(results)
        metrics = OrderedDict([("models_checked", len(models)), ("checks", len(results)),
                               ("drift_warnings", summary["warned"]), ("drift_failures", summary["failed"])])
        for result in results:
            if result.rule_id.endswith(".score_psi") and result.observed_value is not None:
                metrics["psi.%s" % result.rule_id.split(".")[1]] = result.observed_value
        return metrics

    def notify(self, drifted):
        from store_analytics.monitoring.alerting import AlertManager, format_alert_body, render_html_table

        rows = [OrderedDict([("check", r.rule_id), ("table", r.table_name), ("column", r.column_name),
                             ("status", r.status), ("psi / value", r.observed_value),
                             ("threshold", r.threshold_value)]) for r in drifted]
        level = "CRITICAL" if any(r.status == DQ_FAIL for r in drifted) else "WARN"
        recipients = self.config.get_list("models.defaults.owner_emails") or None
        body = format_alert_body("Model drift %s (baseline %s)" % (self.run_date_str, format_date(self.baseline_date)),
                                 "%d check(s) outside the stability thresholds." % len(rows),
                                 [("Drifting checks", render_html_table(rows))])
        alerts = AlertManager(self.config, dry_run=self.dry_run)
        if recipients:
            alerts.send_email("Model drift %s" % self.run_date_str, body, recipients)
        alerts.notify(level, "Model drift %s: %d check(s)" % (self.run_date_str, len(rows)), body)


if __name__ == "__main__":
    import sys
    sys.exit(ModelDriftMonitorJob.main())
