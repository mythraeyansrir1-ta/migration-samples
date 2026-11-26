"""Packaging for the synthmart pipelines.

The egg/zip produced by ``make package`` is shipped to the cluster and passed to
spark-submit with --py-files. src/synthmart/legacy is Python 2 only and is
excluded from the package (it still runs from the edge node with python2.7).
"""

from setuptools import find_packages, setup

setup(
    name="synthmart",
    version="3.8.2",
    description="Synthetic Cloudera data-mart pipelines (fixture)",
    package_dir={"": "src"},
    packages=find_packages("src", exclude=["synthmart.legacy", "synthmart.legacy.*"]),
    python_requires=">=3.6",
    install_requires=[
        "py4j==0.10.7",
    ],
    extras_require={
        "local": ["pyspark==2.4.8", "pandas==0.25.3", "pyarrow==0.15.1"],
        "impala": ["impyla==0.16.3"],
    },
    entry_points={
        "console_scripts": [
            "synthmart-core-backfill=synthmart.data_engineering.backfill_runner:main",
            "synthmart-feature-backfill=synthmart.features.feature_backfill:main",
            "synthmart-sql=synthmart.analytics.sql_runner:main",
            "synthmart-adhoc=synthmart.analytics.ad_hoc_queries:main",
        ],
    },
)
