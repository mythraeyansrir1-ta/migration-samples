"""
Daily churn scoring (``score_churn``).

Scores every active SynthRewards member (purchase in the last
``models.churn_gbt.population.max_recency_days`` days, current and not deleted) with the
champion version of ``churn_gbt`` and - while one is configured - shadow-scores the
challenger on the same feature frame.  Output: ``synth_mart.customer_model_scores``
partition ``(score_dt = run date, model_family = 'churn')``, one row per customer and model
version, ``is_champion`` telling them apart.  Downstream only champion rows are used
(customer_360, CRM publish); challenger rows feed ChampionChallengerJob.

Score columns
-------------
``score``          calibrated churn probability (Platt on the raw GBT margin:
                   ``1 / (1 + exp(a*f + b))``, constants from the pickle / models.yaml)
``score_band``     LOW / MEDIUM / HIGH / CRITICAL by the configured lower bounds
``score_details``  ``margin``, ``raw_probability`` (sigmoid of the margin) and
                   ``calibrated_probability``
``top_drivers``    the ``top_drivers`` largest absolute path contributions (feature,
                   contribution on the logit scale), champion only unless
                   ``--param challenger_drivers=true``

Both versions are written in one ``write_table`` call: the overwrite is dynamic per
partition, so writing them separately would let the second write wipe the first.
"""
import collections
import datetime

from store_analytics.common.constants import STATUS_PARTIAL
from store_analytics.common.date_utils import utc_now
from store_analytics.common.exceptions import DataQualityError, ModelLoadError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import score_postprocess as post
from store_analytics.scoring.feature_assembler import FeatureAssembler
from store_analytics.scoring.model_loader import ModelLoader, TreeEnsembleModel
from store_analytics.scoring.model_registry import ModelRegistry
from store_analytics.scoring.pandas_udf_scoring import add_drivers_column, add_margin_column, driver_type

MODEL_NAME = "churn_gbt"
MODEL_FAMILY = "churn"
HIGH_RISK_BANDS = ("HIGH", "CRITICAL")


class ChurnScoringJob(SparkJob):
    """Score churn probability for active members with champion (and shadow challenger) models."""

    job_name = "score_churn"
    pipeline = "customer_360"
    input_tables = (Tables.V_CUSTOMER_FEATURES_LATEST, Tables.V_CUSTOMER_CURRENT)
    output_tables = (Tables.MART_CUSTOMER_MODEL_SCORES,)
    input_sources = ("hdfs:/data/synthmart/models/churn_gbt",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(ChurnScoringJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.registry = None
        self.loader = None
        self.warnings = []

    # ------------------------------------------------------------------------------------
    # collaborators (replaceable in tests)
    # ------------------------------------------------------------------------------------
    def _registry(self):
        if self.registry is None:
            self.registry = ModelRegistry(self.config)
        return self.registry

    def _loader(self):
        if self.loader is None:
            self.loader = ModelLoader(self.config, registry=self._registry())
        return self.loader

    def _assembler(self):
        return FeatureAssembler(self.spark, self.config, self.run_date, read_table=self.read_table,
                                logger=self.logger)

    # ------------------------------------------------------------------------------------
    # model selection
    # ------------------------------------------------------------------------------------
    def load_bundles(self):
        """Champion (mandatory) and challenger (best effort) bundles."""
        registry = self._registry()
        spec = registry.get_model(MODEL_NAME)
        champion_version = self.param("model_version") or spec.champion_version
        champion = self._loader().load(MODEL_NAME, champion_version, spark=self.spark)
        if champion_version != spec.champion_version:
            self.logger.warning("Scoring %s %s instead of configured champion %s (--param model_version)",
                                MODEL_NAME, champion_version, spec.champion_version)
            champion.role = "champion"
        self._check_scorable(champion)
        bundles = [champion]
        wants_shadow = spec.get("shadow_challenger", True) and not self.param("skip_challenger", False, cast=bool)
        if spec.has_challenger and wants_shadow:
            try:
                challenger = self._loader().load(MODEL_NAME, spec.challenger_version, spark=self.spark)
                self._check_scorable(challenger)
                bundles.append(challenger)
            except (ModelLoadError, IOError) as exc:
                message = "challenger %s not scored: %s" % (spec.challenger_version, exc)
                self.logger.warning(message)
                self.warnings.append(message)
        elif spec.has_challenger:
            self.logger.info("Shadow scoring of %s disabled", spec.challenger_version)
        return spec, bundles

    @staticmethod
    def _check_scorable(bundle):
        if not isinstance(bundle.model, TreeEnsembleModel):
            raise ModelLoadError("churn scoring needs a dict tree ensemble, got %s" % type(bundle.model).__name__,
                                 model_name=bundle.name, version=bundle.version)
        calibration = bundle.calibration
        if calibration.get("method") == "platt" and not all(k in calibration for k in ("a", "b")):
            raise ModelLoadError("Platt calibration without a/b constants", model_name=bundle.name,
                                 version=bundle.version)

    # ------------------------------------------------------------------------------------
    # scoring
    # ------------------------------------------------------------------------------------
    @staticmethod
    def feature_caps(bundle):
        """Caps applied before scoring (5.x clips frequency features, see its manifest)."""
        caps = dict(bundle.manifest.get("feature_caps") or {})
        caps.update(getattr(bundle.model, "metadata", {}).get("feature_caps") or {})
        return dict((name, float(cap)) for name, cap in caps.items() if name in bundle.features)

    def apply_caps(self, frame, bundle):
        from pyspark.sql import functions as F
        for name, cap in sorted(self.feature_caps(bundle).items()):
            frame = frame.withColumn(name, F.when(F.col(name).isNull(), F.col(name))
                                     .otherwise(F.least(F.col(name), F.lit(cap))))
        return frame

    @staticmethod
    def probability_expression(margin_col, calibration):
        """Spark expression for the calibrated probability (no UDF needed)."""
        from pyspark.sql import functions as F
        margin = F.col(margin_col)
        method = str((calibration or {}).get("method") or "sigmoid").lower()
        if method == "platt":
            z = F.lit(float(calibration["a"])) * margin + F.lit(float(calibration["b"]))
            return F.lit(1.0) / (F.lit(1.0) + F.exp(z))
        if method in ("sigmoid", "logistic"):
            return F.lit(1.0) / (F.lit(1.0) + F.exp(-margin))
        raise ModelLoadError("calibration method %r not supported in churn scoring" % method)

    def drivers_wanted(self, bundle):
        if bundle.is_champion:
            return int(self._registry().setting(MODEL_NAME, "top_drivers", 5))
        if self.param("challenger_drivers", False, cast=bool):
            return int(self._registry().setting(MODEL_NAME, "top_drivers", 5))
        return 0

    def score_bundle(self, features_df, bundle, scored_ts):
        """Score ``features_df`` with one bundle; returns frame in output column order."""
        from pyspark.sql import functions as F
        features = bundle.features
        frame = self.apply_caps(features_df, bundle)
        frame, broadcast = add_margin_column(frame, bundle.model, features, config=self.config, spark=self.spark)
        frame = (frame
                 .withColumn("raw_probability", self.probability_expression("margin", {"method": "sigmoid"}))
                 .withColumn("score", self.probability_expression("margin", bundle.calibration)))
        frame = frame.withColumn("score_band", post.band_expression("score", bundle.score_bands))
        frame = frame.withColumn("score_details", F.create_map(
            F.lit("margin"), F.col("margin"),
            F.lit("raw_probability"), F.col("raw_probability"),
            F.lit("calibrated_probability"), F.col("score")))
        n_drivers = self.drivers_wanted(bundle)
        if n_drivers:
            frame = add_drivers_column(frame, bundle.model, features, n_drivers, spark=self.spark,
                                       broadcast=broadcast)
        else:
            frame = frame.withColumn("top_drivers", F.lit(None).cast(driver_type()))
        frame = post.add_output_columns(frame, bundle.name, bundle.version, MODEL_FAMILY, bundle.is_champion,
                                        self.run_date_str, scored_ts)
        return post.select_output(frame)

    # ------------------------------------------------------------------------------------
    # checks
    # ------------------------------------------------------------------------------------
    def check_bundle_output(self, scored, bundle, expected_rows):
        summary = post.score_summary(scored)
        label = "%s %s" % (bundle.name, bundle.version)
        max_null = float(self._registry().setting(MODEL_NAME, "max_null_score_pct", 0.5))
        self.warnings.extend(post.check_score_sanity(summary, expected_rows=expected_rows, max_null_pct=max_null,
                                                     model_label=label))
        return summary

    def check_high_risk_budget(self, summary, bundle):
        """HIGH + CRITICAL share against the retention budget (models.yaml max_high_risk_pct)."""
        share = post.high_risk_share(summary.get("bands") or {}, HIGH_RISK_BANDS)
        budget = self._registry().setting(MODEL_NAME, "max_high_risk_pct")
        if budget is None:
            budget = self.config.get("business.kpi_targets.churn_high_risk_pct")
        exceeded = budget is not None and share > float(budget)
        if exceeded:
            message = ("%s %s puts %.2f%% of customers in HIGH/CRITICAL, above the %.1f%% retention budget"
                       % (bundle.name, bundle.version, share, float(budget)))
            if bundle.is_champion:
                self.logger.warning(message)
                self.warnings.append(message)
            else:
                self.logger.info(message)
        return share, exceeded

    def tier_summary(self, scored):
        """HIGH + CRITICAL share per loyalty tier for the champion (retention budget by tier)."""
        from pyspark.sql import functions as F
        tiers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk", "loyalty_tier"])
        rows = (scored.join(tiers, "customer_sk", "left")
                .groupBy(F.coalesce(F.col("loyalty_tier"), F.lit("UNKNOWN")).alias("tier"))
                .agg(F.count(F.lit(1)).alias("customers"),
                     F.sum(F.when(F.col("score_band").isin(*HIGH_RISK_BANDS), 1).otherwise(0)).alias("high_risk"),
                     F.avg("score").alias("mean_score"))
                .collect())
        summary = collections.OrderedDict()
        for row in sorted(rows, key=lambda r: str(r["tier"])):
            customers = int(row["customers"] or 0)
            summary["tier.%s.customers" % row["tier"]] = customers
            summary["tier.%s.high_risk_pct" % row["tier"]] = round(100.0 * (row["high_risk"] or 0) / customers, 4) \
                if customers else 0.0
            summary["tier.%s.mean_score" % row["tier"]] = None if row["mean_score"] is None \
                else round(float(row["mean_score"]), 6)
        return summary

    # ------------------------------------------------------------------------------------
    # execute
    # ------------------------------------------------------------------------------------
    def execute(self):
        spec, bundles = self.load_bundles()
        population = spec.get("population") or {}
        if "max_recency_days" not in population:
            population = dict(population, max_recency_days=self.config.get("business.churn_inactivity_days", 120))
        assembler = self._assembler()
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk"])
        features_df, features = assembler.assemble_for_models(bundles, population=population, customers=customers)
        features_df = self.persist(features_df)
        input_rows = features_df.count()
        metrics = collections.OrderedDict()
        metrics.update(assembler.stats)
        metrics["customers_eligible"] = input_rows
        metrics["model_inputs"] = len(features)
        if input_rows == 0:
            raise DataQualityError("no eligible customers to score for %s" % self.run_date_str,
                                   rule_id="SCORING_EMPTY_POPULATION")

        scored_ts = utc_now().replace(microsecond=0)
        if isinstance(scored_ts, datetime.datetime) and scored_ts.tzinfo is not None:
            scored_ts = scored_ts.replace(tzinfo=None)
        outputs, frames_by_role = [], {}
        for bundle in bundles:
            scored = self.persist(self.score_bundle(features_df, bundle, scored_ts))
            summary = self.check_bundle_output(scored, bundle, input_rows)
            share, exceeded = self.check_high_risk_budget(summary, bundle)
            prefix = "%s.%s" % (MODEL_FAMILY, bundle.role)
            metrics.update(post.flatten_summary(prefix, summary))
            metrics["%s.version" % prefix] = bundle.version
            metrics["%s.high_risk_pct" % prefix] = share
            metrics["%s.high_risk_budget_exceeded" % prefix] = exceeded
            outputs.append(scored)
            frames_by_role[bundle.role] = scored

        if "champion" in frames_by_role:
            metrics.update(("%s.%s" % (MODEL_FAMILY, k), v) for k, v in self.tier_summary(frames_by_role["champion"]).items())
        if "champion" in frames_by_role and "challenger" in frames_by_role:
            comparison = post.compare_scores(frames_by_role["champion"], frames_by_role["challenger"])
            metrics.update(("shadow.%s" % k, v) for k, v in comparison.items())
            self.logger.info("Champion vs challenger: %s", dict(comparison))

        result = outputs[0]
        for frame in outputs[1:]:
            result = result.unionByName(frame)
        self.write_table(result, Tables.MART_CUSTOMER_MODEL_SCORES)
        metrics["rows_scored"] = input_rows * len(outputs)
        metrics["models_scored"] = ",".join("%s:%s" % (b.version, b.role) for b in bundles)
        if self.warnings:
            metrics["warnings"] = " | ".join(self.warnings)
        challenger_expected = spec.has_challenger and spec.get("shadow_challenger", True) \
            and not self.param("skip_challenger", False, cast=bool)
        if challenger_expected and "challenger" not in frames_by_role:
            metrics["status"] = STATUS_PARTIAL
            metrics["partial_reason"] = "challenger %s could not be scored" % spec.challenger_version
        return metrics


def score_rows(bundle, rows, n_drivers=5):
    """Score dict rows in pure Python exactly like the job (notebooks, support tickets).

    Returns one dict per row with ``margin``, ``score``, ``score_band`` and ``top_drivers``.
    """
    from store_analytics.scoring.feature_assembler import derive_row_features
    model = bundle.model
    out = []
    for row in rows:
        prepared = derive_row_features(row)
        values = [prepared.get(name) for name in model.features]
        values = [None if v is None else float(v) for v in values]
        margin = model.predict_margin(values)
        score = post.calibrate(margin, bundle.calibration)
        _, contrib = model.contributions(values)
        out.append(collections.OrderedDict([
            ("customer_sk", row.get("customer_sk")),
            ("margin", margin),
            ("score", score),
            ("score_band", post.assign_band(score, bundle.score_bands)),
            ("top_drivers", post.top_drivers(model.features, contrib, n=n_drivers)),
        ]))
    return out


if __name__ == "__main__":
    import sys
    sys.exit(ChurnScoringJob.main())
