"""
Legacy department propensity scoring with the 2018 MLlib models (``score_propensity_legacy``).

``propensity_legacy_lr`` 1.0.7 is eight binary ``pyspark.mllib`` logistic regressions (one
per department, ``LogisticRegressionWithLBFGS``) saved under
``/data/synthmart/models/propensity_legacy_lr/1.0.7/mllib_model/<DEPARTMENT>/``.  It was
replaced by ``propensity_category`` in 2022 but two CRM journeys (lapsed-member welcome
back, pharmacy refill reminders) still read its scores, so it keeps running nightly until
RDE-2155 moves them.

The models only saw five RFM inputs, min-max scaled with ranges that were never saved with
the model (they live in models.yaml ``feature_scaling``).  Scoring follows the original
RDD-based code path: rows -> ``DenseVector`` -> ``model.predict`` with the threshold
cleared, so ``predict`` returns the probability instead of a 0/1 label.

Output: ``customer_model_scores`` family ``propensity_legacy``; ``score`` = highest
department probability, ``score_details`` = probability per department, ``top_drivers`` =
departments by probability (``feature`` = department, ``contribution`` = probability).
"""
import collections

from store_analytics.common.date_utils import utc_now
from store_analytics.common.exceptions import DataQualityError, ModelLoadError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import score_postprocess as post
from store_analytics.scoring.feature_assembler import FeatureAssembler

MODEL_NAME = "propensity_legacy_lr"
MODEL_FAMILY = "propensity_legacy"
TOP_DEPARTMENTS = 3


def min_max_scale(values, features, scaling):
    """Scale to [0, 1] with the configured ``[min, max]``; NULL -> 0, outside the range clipped."""
    scaled = []
    for name, value in zip(features, values):
        low, high = scaling.get(name, (0.0, 1.0))
        low, high = float(low), float(high)
        if value is None:
            scaled.append(0.0)
            continue
        span = high - low
        x = (float(value) - low) / span if span else 0.0
        scaled.append(max(0.0, min(1.0, x)))
    return scaled


def score_vector(models, vector):
    """``{department: probability}`` for one feature vector (thresholds must be cleared)."""
    return dict((cls, float(model.predict(vector))) for cls, model in models.items())


def rank_departments(probabilities, top_n=TOP_DEPARTMENTS):
    ranked = sorted(probabilities.items(), key=lambda kv: (-kv[1], kv[0]))
    return [(cls, round(p, 6)) for cls, p in ranked[:top_n]]


class LegacyMllibPropensityJob(SparkJob):
    """Score the legacy MLlib department propensity models (RDD API)."""

    job_name = "score_propensity_legacy"
    pipeline = "customer_360"
    input_tables = (Tables.V_CUSTOMER_FEATURES_LATEST, Tables.V_CUSTOMER_CURRENT)
    output_tables = (Tables.MART_CUSTOMER_MODEL_SCORES,)
    input_sources = ("hdfs:/data/synthmart/models/propensity_legacy_lr",)
    spark_profile = "medium"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(LegacyMllibPropensityJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.registry = None
        self.loader = None

    def _registry(self):
        if self.registry is None:
            from store_analytics.scoring.model_registry import ModelRegistry
            self.registry = ModelRegistry(self.config)
        return self.registry

    def _loader(self):
        if self.loader is None:
            from store_analytics.scoring.model_loader import ModelLoader
            self.loader = ModelLoader(self.config, registry=self._registry())
        return self.loader

    def load_models(self, spec):
        bundle = self._loader().load(MODEL_NAME, spec.champion_version, spark=self.spark)
        models = bundle.model
        if not isinstance(models, dict) or not models:
            raise ModelLoadError("expected one MLlib model per department", model_name=MODEL_NAME,
                                 version=bundle.version)
        missing = [c for c in spec.classes if c not in models]
        if missing:
            raise ModelLoadError("no MLlib model for department(s) %s" % ", ".join(missing), model_name=MODEL_NAME,
                                 version=bundle.version)
        for cls, model in models.items():
            if getattr(model, "numFeatures", len(spec.features)) != len(spec.features):
                raise ModelLoadError("model %s expects %s features, configured %d"
                                     % (cls, model.numFeatures, len(spec.features)), model_name=MODEL_NAME)
            model.clearThreshold()
        return bundle, models

    def score_rdd(self, features_df, features, scaling, models):
        """RDD of ``(customer_sk, loyalty_id, {department: probability})``."""
        from pyspark.mllib.linalg import Vectors
        sc = self.spark.sparkContext
        models_bc = sc.broadcast(models)
        scaling_local = dict((k, tuple(v)) for k, v in scaling.items())
        feature_list = list(features)

        def to_vector(row):
            values = [row[name] for name in feature_list]
            return row["customer_sk"], row["loyalty_id"], Vectors.dense(min_max_scale(values, feature_list,
                                                                                      scaling_local))

        vectors = features_df.select(*(["customer_sk", "loyalty_id"] + feature_list)).rdd.map(to_vector)
        return vectors.map(lambda item: (item[0], item[1], score_vector(models_bc.value, item[2])))

    def to_frame(self, scored_rdd, spec, bundle, scored_ts):
        from pyspark.sql.types import DoubleType, LongType, MapType, StringType, StructField, StructType
        from store_analytics.scoring.pandas_udf_scoring import driver_type
        schema = StructType([
            StructField("customer_sk", LongType(), True), StructField("loyalty_id", StringType(), True),
            StructField("score", DoubleType(), True),
            StructField("score_details", MapType(StringType(), DoubleType()), True),
            StructField("top_drivers", driver_type(), True)])
        top_n = int(spec.get("top_departments", TOP_DEPARTMENTS))

        def to_row(item):
            customer_sk, loyalty_id, probabilities = item
            ranked = rank_departments(probabilities, top_n)
            return (int(customer_sk) if customer_sk is not None else None, loyalty_id,
                    ranked[0][1] if ranked else None,
                    dict((k, round(v, 6)) for k, v in probabilities.items()), ranked)

        frame = self.spark.createDataFrame(scored_rdd.map(to_row), schema)
        frame = frame.withColumn("score_band", post.band_expression("score", spec.score_bands))
        return post.add_output_columns(frame, MODEL_NAME, bundle.version, MODEL_FAMILY, True, self.run_date_str,
                                       scored_ts)

    def execute(self):
        spec = self._registry().get_model(MODEL_NAME)
        bundle, models = self.load_models(spec)
        scaling = spec.get("feature_scaling") or {}
        unscaled = [f for f in spec.features if f not in scaling]
        if unscaled:
            self.logger.warning("No min-max range for %s; values are used as [0, 1] already", unscaled)
        assembler = FeatureAssembler(self.spark, self.config, self.run_date, read_table=self.read_table,
                                     logger=self.logger)
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk"])
        population = spec.get("population") or {"max_recency_days": 365, "exclude_deleted": True}
        features_df = self.persist(assembler.assemble(spec.features, population=population, customers=customers))
        eligible = features_df.count()
        if eligible == 0:
            raise DataQualityError("no eligible customers for legacy propensity scoring",
                                   rule_id="SCORING_EMPTY_POPULATION")
        scored_ts = utc_now().replace(microsecond=0, tzinfo=None)
        scored = self.persist(self.to_frame(self.score_rdd(features_df, spec.features, scaling, models), spec,
                                            bundle, scored_ts))
        summary = post.score_summary(scored)
        warnings = post.check_score_sanity(summary, expected_rows=eligible, model_label="%s %s"
                                           % (MODEL_NAME, bundle.version))
        self.write_table(post.select_output(scored), Tables.MART_CUSTOMER_MODEL_SCORES)
        metrics = collections.OrderedDict(assembler.stats)
        metrics["customers_eligible"] = eligible
        metrics["model_version"] = bundle.version
        metrics["departments"] = len(models)
        metrics.update(post.flatten_summary(MODEL_FAMILY, summary))
        if warnings:
            metrics["warnings"] = " | ".join(warnings)
        return metrics


if __name__ == "__main__":
    import sys
    sys.exit(LegacyMllibPropensityJob.main())
