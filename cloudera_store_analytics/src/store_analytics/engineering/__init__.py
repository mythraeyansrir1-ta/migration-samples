"""
Data engineering layer of the Retail Analytics Data Mart: raw -> stage -> core.

Sub-packages and shared modules
-------------------------------
``engineering.staging``
    One job per landing feed that cleanses, validates and de-duplicates the raw (string)
    Hive tables into the typed ``synth_stage`` tables.  Rows that fail validation go to the
    feed's reject directory, never silently away.
``engineering.core``
    Dimension and fact builders (SCD1/SCD2 dimensions, sales/returns/inventory/loyalty
    facts, web sessions, the daily price/promotion bridge).
``engineering.dedup_engine``
    Pluggable de-duplication strategies shared by staging and core
    (``deduplicate_with_strategy(df, get_strategy("latest", ...))``).
``engineering.late_arriving_handler``
    Splits a batch into on-time and late rows and works out which date partitions have to
    be rewritten (POS receipts can arrive up to ``business.late_arrival_window_days`` late).
``engineering.incremental_load_manager`` / ``engineering.compaction_job``
    Watermarks for incremental loads and small-file compaction.

Nothing is imported here on purpose: the job modules pull in pyspark and the edge-node
tooling imports this package without a Spark installation.
"""

__all__ = [
    "staging",
    "core",
    "dedup_engine",
    "late_arriving_handler",
    "incremental_load_manager",
    "compaction_job",
]
