"""
Model scoring for the customer_360 and inventory_replenishment pipelines.

Modules
-------
``model_registry``          models.yaml view: versions, artifact / manifest paths, bands, calibration
``model_loader``            fetches artifacts from HDFS into the local model cache and turns them
                            into scorable objects (dict tree ensembles, coefficient models,
                            Spark ML / MLlib models)
``feature_assembler``       customer feature frame for a set of models (v_customer_features_latest)
``pandas_udf_scoring``      executor-side scoring helpers (scalar pandas UDFs, RDD fallback)
``score_postprocess``       calibration, bands, top drivers, score sanity checks
``churn_scoring``           ChurnScoringJob            (score_churn)
``propensity_scoring``      PropensityScoringJob       (score_propensity)
``legacy_mllib_scoring``    LegacyMllibPropensityJob   (score_propensity_legacy)
``demand_forecast_scoring`` DemandForecastScoringJob   (score_demand_forecast)
``champion_challenger``     ChampionChallengerJob      (eval_champion_challenger)
``score_publisher``         ScorePublishJob            (publish_scores)

Batch orchestration (freshness checks, retries, step order) lives in
``store_analytics.jobs.run_scoring``.
"""

__all__ = [
    "champion_challenger",
    "churn_scoring",
    "demand_forecast_scoring",
    "feature_assembler",
    "legacy_mllib_scoring",
    "model_loader",
    "model_registry",
    "pandas_udf_scoring",
    "propensity_scoring",
    "score_postprocess",
    "score_publisher",
]
