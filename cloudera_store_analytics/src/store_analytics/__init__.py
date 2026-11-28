"""
store_analytics -- SynthMart Retail Analytics Data Mart (CDH 6.3 / Spark 2.4 / Hive / Impala).

Package layout
--------------
common       shared plumbing: configuration, Spark session, job base class, SQL runner, audit, registries
ingestion    landing-zone validation and raw-layer loads for the 12 upstream feeds plus the JDBC extracts
engineering  staging cleanse, dimensions (SCD1/SCD2), facts, web sessionization, price/promo bridge
features     customer / product / store feature tables, basket affinity, price elasticity, LTV history
analytics    mart builders (customer 360, inventory health, promo effectiveness, exec KPIs, ...)
scoring      model loading and batch scoring (churn, propensity, demand forecast)
monitoring   data quality, row-count reconciliation, SLA, drift detection, alerting
reporting    report rendering and distribution
jobs         spark2-submit entry points invoked by the Oozie workflows under dags/
legacy       pre-2020 code kept for reference and DR paths (see docs/known_defects_and_legacy.md)

The package is deployed to the cluster as ``/apps/synthmart/python/store_analytics.zip``
(``make package``) and shipped to the executors with ``--py-files``.
"""
from store_analytics.version import __version__, get_version

__all__ = ["__version__", "get_version"]
