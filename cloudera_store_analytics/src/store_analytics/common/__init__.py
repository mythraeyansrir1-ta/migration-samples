"""Shared building blocks of the SynthMart store analytics jobs.

Foundation
    constants, exceptions, config_loader, logging_utils, cli, version info
Spark and job framework
    spark_session, job_base (SparkJob), sql_runner, audit, date_utils
Registries
    table_registry (Tables), path_registry (HdfsPaths), schema_registry
Platform utilities
    hdfs_utils, hive_utils, impala_utils, jdbc_utils, secrets, retry, metrics_publisher
Data utilities
    dataframe_utils, partition_utils, dq_framework, udfs, business_rules

Nothing is imported here on purpose.  Several modules need pyspark, which is not on the
path of the pure-Python tooling (Oozie shell actions, scripts/validate_landing_files.py,
the business-rule tests), and importing the whole package would also pull py4j into the
UDF workers.  Import the submodule you need::

    from store_analytics.common.hdfs_utils import HdfsClient
    from store_analytics.common.business_rules import round_money
"""

__all__ = [
    "audit",
    "business_rules",
    "cli",
    "config_loader",
    "constants",
    "dataframe_utils",
    "date_utils",
    "dq_framework",
    "exceptions",
    "hdfs_utils",
    "hive_utils",
    "impala_utils",
    "jdbc_utils",
    "job_base",
    "logging_utils",
    "metrics_publisher",
    "partition_utils",
    "path_registry",
    "retry",
    "schema_registry",
    "secrets",
    "spark_session",
    "sql_runner",
    "table_registry",
    "udfs",
]
