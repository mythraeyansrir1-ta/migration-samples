"""
sa_testkit - shared test infrastructure of the store_analytics test-suite.

Modules
-------
``spark_helpers``  typed frame construction (``create_df``, ``table_df``), comparisons
                   (``assert_rows_equal``, ``assert_schema_contains``), ``stub_job_io`` for
                   SparkJob instances and ``materialize_tables`` for SQL-file tests
``builders``       ``<table>_df(spark, rows=None)`` builders over the sample data and
                   ``frames_for(spark, job.input_tables)``
``sample_rows``    the canonical, internally consistent sample rows (2024-01-14/15) plus
                   landing-file and control-file renderings for ingestion tests
``fakes``          FakeHdfs, CommandRecorder, FakeSmtp, FakeResponse, FakeRequestsSession,
                   RecordingSqlRunner, FakeAlertManager

``tests/conftest.py`` puts ``src`` and ``tests`` on ``sys.path``, so test modules import
``from sa_testkit.builders import fact_sales_line_df`` directly.  Nothing here starts Spark
on import; pyspark is only needed by the functions that build DataFrames.
"""

__all__ = ["builders", "fakes", "sample_rows", "spark_helpers"]
