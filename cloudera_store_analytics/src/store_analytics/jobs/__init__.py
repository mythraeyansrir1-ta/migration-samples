"""
Entry points of the store_analytics pipelines.

Every ``run_*.py`` module in this package is a spark2-submit entry point (deployed to
``/apps/synthmart/python/jobs/`` and referenced from the Oozie workflows under
``dags/workflows``) and a console script (``sa-run-*``, see setup.py).  They all resolve
their steps through :mod:`store_analytics.jobs.step_registry`, which maps
``(group, step)`` to the job class doing the work::

    spark2-submit ... run_core_build.py --env prod --run-date 2024-01-15 --step dim_store,fact_sales

Runners:

=====================  ========================================================
run_ingestion          landing files and JDBC extracts into synth_raw / stage
run_staging            synth_raw -> synth_stage (Spark, legacy HQL on demand)
run_core_build         dimensions, facts, sessionization, price/promo bridge
run_features           feature tables with weekly / period-end gates
run_scoring            batch scoring driver (freshness checks, retries)
run_marts              mart builders and ad-hoc mart SQL files
run_dq                 data quality, reconciliation, SLA, drift, audit report
run_reports            report extracts and distribution
run_heavy_backfill     chunked multi-hour backfills from config/heavy_jobs.yaml
run_maintenance        compaction, statistics, partition retention, repairs
=====================  ========================================================
"""

RUNNER_MODULES = (
    "run_ingestion",
    "run_staging",
    "run_core_build",
    "run_features",
    "run_scoring",
    "run_marts",
    "run_dq",
    "run_reports",
    "run_heavy_backfill",
    "run_maintenance",
)

__all__ = ["RUNNER_MODULES"]
