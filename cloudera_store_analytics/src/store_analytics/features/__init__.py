"""
Feature engineering layer of the Retail Analytics Data Mart (``synth_features``).

Daily, weekly and period-end jobs that turn the core facts into model and reporting
features.  Every job derives from :class:`store_analytics.features.feature_base.FeatureJob`
and writes one partition of a ``synth_features`` table plus a metadata JSON next to it
(``/data/synthmart/warehouse/features/_metadata/<table>/<partition>.json``).

Modules
-------
customer_rfm               CustomerRfmJob               customer_rfm_daily (daily)
customer_behavior          CustomerBehaviorFeaturesJob  customer_behavior_features (daily)
customer_ltv_history       CustomerLtvHistoryJob        customer_ltv_history (monthly / heavy rebuild)
product_demand_features    ProductDemandFeaturesJob     product_demand_features (weekly)
store_performance_features StorePerformanceFeaturesJob  store_performance_features (fiscal period end)
basket_affinity            BasketAffinityJob            basket_affinity_pairs (heavy)
price_elasticity           PriceElasticityJob           price_elasticity_features (heavy)

Shared helpers: feature_definitions (feature catalogue, model feature sets),
feature_validation (range/null checks, PSI), window_specs, seasonality, holiday_calendar.
"""

__all__ = [
    "feature_base",
    "feature_definitions",
    "feature_validation",
    "window_specs",
    "seasonality",
    "holiday_calendar",
    "customer_rfm",
    "customer_behavior",
    "customer_ltv_history",
    "product_demand_features",
    "store_performance_features",
    "basket_affinity",
    "price_elasticity",
    "rdd_legacy_features",
]
