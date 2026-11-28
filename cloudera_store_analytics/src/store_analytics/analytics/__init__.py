"""Analytical marts, exports and the analysis helpers behind them.

Mart writers (``marts`` step group in jobs/step_registry.py)
    customer_360_builder, inventory_health, promo_effectiveness, market_basket_mart,
    exec_kpi_builder
Export-only analyses (``analysis_<step>`` job names, results under /data/synthmart/exports)
    margin_analysis, cohort_analysis, return_rate_analysis, attribution_model,
    replenishment_analysis
Model training
    store_clustering (``train_store_clustering``; centroids are published to the model dir
    and applied by features.store_performance_features at each fiscal period end)
Helpers shared with notebooks and other packages
    statistical_utils, anomaly_detection, category_performance

As in ``store_analytics.common`` nothing is imported here: the helpers that only need
Python (statistical_utils, the pure functions of replenishment_analysis) must stay
importable from the Oozie shell actions and the notebooks' driver-only cells, which do not
always have pyspark on the path.  Import the submodule you need::

    from store_analytics.analytics.store_clustering import assign_store_clusters
"""

__all__ = [
    "anomaly_detection",
    "category_performance",
    "inventory_health",
    "replenishment_analysis",
    "return_rate_analysis",
    "statistical_utils",
    "store_clustering",
]
