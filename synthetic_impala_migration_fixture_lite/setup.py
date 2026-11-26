"""Packaging for minimart. src/legacy (Python 2) is not part of the package."""

from setuptools import find_packages, setup

setup(
    name="minimart",
    version="1.4.0",
    description="Compact synthetic Cloudera data-mart pipelines (fixture)",
    package_dir={"": "src"},
    packages=find_packages("src", include=["minimart", "minimart.*"]),
    python_requires=">=3.6",
    extras_require={"local": ["pyspark==2.4.8", "pandas==0.25.3", "pyarrow==0.15.1"]},
    entry_points={"console_scripts": [
        "minimart-build-core=minimart.data_engineering.build_core:main",
        "minimart-marts=minimart.analytics.marts:main",
        "minimart-exports=minimart.reporting.exports:main",
    ]},
)
