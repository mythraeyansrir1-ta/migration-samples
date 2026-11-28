"""
Department propensity scoring (``score_propensity``).

``propensity_category`` is a one-vs-rest logistic regression per department shipped as a
``coefficients.json``.  Scoring is a dot product, so the whole model is expressed as native
Spark column expressions (fill -> log1p -> standardize -> intercept + sum(w*x) -> sigmoid):
no UDF, no Python workers, and Catalyst evaluates all eight classes in one projection.  A
row UDF over the same model object is kept behind ``--param use_udf=true`` for debugging
differences between the two paths.

Output rows (``customer_model_scores``, family ``propensity``), one per customer:

``score``          probability of the top department
``score_band``     band of the top department's lift (``p / base_rate``) - LOW/MEDIUM/HIGH
``score_details``  probability per department name plus ``top_lift``
``top_drivers``    the departments ranked by lift: ``feature`` = department name,
                   ``contribution`` = lift (CRM reads the first entry as the next best
                   department; customer_360 maps it to ``propensity_top_category``)

Ranking by lift and not by raw probability is deliberate: by raw probability grocery wins
for 97% of the base (see Jupyter_Notebooks/modeling/propensity_model_training).
"""
import collections

from store_analytics.common.date_utils import utc_now
from store_analytics.common.exceptions import DataQualityError, ModelLoadError
from store_analytics.common.job_base import SparkJob
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import score_postprocess as post
from store_analytics.scoring.feature_assembler import FeatureAssembler
from store_analytics.scoring.model_loader import LinearScoringModel, ModelLoader
from store_analytics.scoring.model_registry import ModelRegistry
from store_analytics.scoring.pandas_udf_scoring import make_class_probability_udf

MODEL_NAME = "propensity_category"
MODEL_FAMILY = "propensity"
DEFAULT_TOP_CLASSES = 3
#: warn when one department is the top pick for more than this share of customers
DOMINANT_CLASS_WARN_PCT = 60.0


def _safe_name(cls):
    return "p_%s" % "".join(ch if ch.isalnum() else "_" for ch in str(cls))


def transformed_feature_columns(model):
    """Spark expressions of the model inputs after the coefficient file's transform."""
    from pyspark.sql import functions as F
    columns = []
    for i, name in enumerate(model.features):
        column = F.col(name).cast("double")
        if name in model.fill_zero:
            fill = 0.0
        elif name in model.fill_median:
            fill = float(model.fill_median[name])
        else:
            fill = 0.0
        column = F.coalesce(F.when(F.isnan(column), F.lit(None)).otherwise(column), F.lit(fill))
        if name in model.log1p:
            column = F.log1p(F.greatest(column, F.lit(0.0)))
        if model.mean:
            std = float(model.std[i]) if model.std and float(model.std[i]) > 0 else 1.0
            column = (column - F.lit(float(model.mean[i]))) / F.lit(std)
        columns.append(column)
    return columns


def class_probability_columns(model):
    """``{class: Column}`` with the probability of each class."""
    from pyspark.sql import functions as F
    inputs = transformed_feature_columns(model)
    result = collections.OrderedDict()
    for cls in model.classes:
        linear = F.lit(model.intercepts[cls])
        for weight, column in zip(model.coefficients[cls], inputs):
            if weight != 0.0:
                linear = linear + F.lit(weight) * column
        result[cls] = (F.lit(1.0) / (F.lit(1.0) + F.exp(-linear))) if model.link == "logistic" else linear
    return result


def ranking_column(model, prob_cols, ranking):
    """Array of ``struct(rank_key, probability, lift, department)`` sorted best first."""
    from pyspark.sql import functions as F
    entries = []
    for cls in model.classes:
        base = model.base_rates.get(cls)
        lift = F.col(prob_cols[cls]) / F.lit(float(base)) if base else F.col(prob_cols[cls])
        key = lift if ranking == "p_over_base_rate" else F.col(prob_cols[cls])
        entries.append(F.struct(key.alias("rank_key"), F.col(prob_cols[cls]).alias("probability"),
                                lift.alias("lift"), F.lit(cls).alias("department")))
    return F.sort_array(F.array(*entries), asc=False)


class PropensityScoringJob(SparkJob):
    """Score 30-day department purchase propensity for every member active in the last year."""

    job_name = "score_propensity"
    pipeline = "customer_360"
    input_tables = (Tables.V_CUSTOMER_FEATURES_LATEST, Tables.V_CUSTOMER_CURRENT)
    output_tables = (Tables.MART_CUSTOMER_MODEL_SCORES,)
    input_sources = ("hdfs:/data/synthmart/models/propensity_category",)
    spark_profile = "large"

    def __init__(self, spark, config, run_date, dry_run=False, params=None):
        super(PropensityScoringJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)
        self.registry = None
        self.loader = None

    def _registry(self):
        if self.registry is None:
            self.registry = ModelRegistry(self.config)
        return self.registry

    def _loader(self):
        if self.loader is None:
            self.loader = ModelLoader(self.config, registry=self._registry())
        return self.loader

    def load_bundle(self):
        spec = self._registry().get_model(MODEL_NAME)
        bundle = self._loader().load(MODEL_NAME, self.param("model_version") or spec.champion_version,
                                     spark=self.spark)
        if not isinstance(bundle.model, LinearScoringModel):
            raise ModelLoadError("propensity scoring needs a coefficient model, got %s"
                                 % type(bundle.model).__name__, model_name=MODEL_NAME, version=bundle.version)
        configured = [str(c) for c in spec.classes]
        if configured and sorted(configured) != sorted(bundle.model.classes):
            raise ModelLoadError("model classes %s differ from models.yaml %s" % (bundle.model.classes, configured),
                                 model_name=MODEL_NAME, version=bundle.version)
        missing_rates = [c for c in bundle.model.classes if c not in bundle.model.base_rates]
        if missing_rates and bundle.model.ranking == "p_over_base_rate":
            self.logger.warning("No base rate for %s; their lift equals the raw probability", missing_rates)
        return spec, bundle

    def add_probabilities(self, frame, bundle):
        """Add one ``p_<CLASS>`` column per department."""
        from pyspark.sql import functions as F
        model = bundle.model
        names = collections.OrderedDict((cls, _safe_name(cls)) for cls in model.classes)
        if self.param("use_udf", False, cast=bool):
            broadcast = self.spark.sparkContext.broadcast(model)
            probs = make_class_probability_udf(broadcast)(*[F.col(c) for c in model.features])
            frame = frame.withColumn("__probs", probs)
            for cls, column in names.items():
                frame = frame.withColumn(column, F.col("__probs").getItem(cls))
            return frame.drop("__probs"), names
        for cls, expression in class_probability_columns(model).items():
            frame = frame.withColumn(names[cls], expression)
        return frame, names

    def score(self, features_df, bundle, spec, scored_ts):
        from pyspark.sql import functions as F
        model = bundle.model
        frame, prob_cols = self.add_probabilities(features_df, bundle)
        ranking = spec.get("ranking") or model.ranking
        frame = frame.withColumn("__ranked", ranking_column(model, prob_cols, ranking))
        top_n = int(self.param("top_classes", spec.get("top_classes", DEFAULT_TOP_CLASSES), cast=int))
        frame = (frame
                 .withColumn("score", F.col("__ranked")[0]["probability"])
                 .withColumn("__top_lift", F.col("__ranked")[0]["lift"])
                 .withColumn("top_department", F.col("__ranked")[0]["department"]))
        frame = frame.withColumn("score_band", post.band_expression("__top_lift", spec.score_bands))
        detail_args = []
        for cls in model.classes:
            detail_args.extend([F.lit(cls), F.col(prob_cols[cls])])
        detail_args.extend([F.lit("top_lift"), F.col("__top_lift")])
        frame = frame.withColumn("score_details", F.create_map(*detail_args))
        drivers = [F.struct(F.col("__ranked")[i]["department"].alias("feature"),
                            F.round(F.col("__ranked")[i]["lift"], 6).alias("contribution"))
                   for i in range(min(top_n, len(model.classes)))]
        frame = frame.withColumn("top_drivers", F.array(*drivers))
        return post.add_output_columns(frame, bundle.name, bundle.version, MODEL_FAMILY, bundle.is_champion,
                                       self.run_date_str, scored_ts)

    def top_department_mix(self, scored):
        counts = collections.OrderedDict()
        for row in scored.groupBy("top_department").count().collect():
            counts[row["top_department"]] = int(row["count"])
        total = sum(counts.values()) or 1
        mix = collections.OrderedDict((k, round(100.0 * v / total, 4)) for k, v in
                                      sorted(counts.items(), key=lambda kv: -kv[1]))
        dominant = [k for k, pct in mix.items() if pct > DOMINANT_CLASS_WARN_PCT]
        if dominant:
            self.logger.warning("Department %s is the top pick for %.1f%% of customers - check base rates",
                                dominant[0], mix[dominant[0]])
        return mix

    def execute(self):
        spec, bundle = self.load_bundle()
        assembler = FeatureAssembler(self.spark, self.config, self.run_date, read_table=self.read_table,
                                     logger=self.logger)
        customers = self.read_table(Tables.V_CUSTOMER_CURRENT, columns=["customer_sk"])
        features_df = assembler.assemble(bundle.features, population=spec.get("population"), customers=customers)
        features_df = self.persist(features_df)
        eligible = features_df.count()
        if eligible == 0:
            raise DataQualityError("no eligible customers for propensity scoring on %s" % self.run_date_str,
                                   rule_id="SCORING_EMPTY_POPULATION")
        scored_ts = utc_now().replace(microsecond=0, tzinfo=None)
        scored = self.persist(self.score(features_df, bundle, spec, scored_ts))
        summary = post.score_summary(scored)
        warnings = post.check_score_sanity(summary, expected_rows=eligible,
                                           max_null_pct=float(spec.get("max_null_score_pct", 0.5)),
                                           model_label="%s %s" % (bundle.name, bundle.version))
        mix = self.top_department_mix(scored)
        self.write_table(post.select_output(scored), Tables.MART_CUSTOMER_MODEL_SCORES)
        metrics = collections.OrderedDict(assembler.stats)
        metrics["customers_eligible"] = eligible
        metrics["model_version"] = bundle.version
        metrics.update(post.flatten_summary(MODEL_FAMILY, summary))
        metrics.update(("top_department_pct.%s" % k, v) for k, v in mix.items())
        if warnings:
            metrics["warnings"] = " | ".join(warnings)
        return metrics


def score_rows(model, rows, top_n=DEFAULT_TOP_CLASSES):
    """Pure-Python scoring of dict rows (same transform and ranking as the job)."""
    from store_analytics.scoring.feature_assembler import derive_row_features
    out = []
    for row in rows:
        probabilities = model.predict_proba(derive_row_features(row))
        ranked = post.rank_propensities(probabilities, model.base_rates, model.ranking)
        out.append(collections.OrderedDict([
            ("customer_sk", row.get("customer_sk")),
            ("probabilities", probabilities),
            ("top_department", ranked[0][0] if ranked else None),
            ("score", ranked[0][1] if ranked else None),
            ("top_lift", ranked[0][2] if ranked else None),
            ("ranked", ranked[:top_n]),
        ]))
    return out


if __name__ == "__main__":
    import sys
    sys.exit(PropensityScoringJob.main())
