#!/usr/bin/env python
"""
Packaging for store_analytics (SynthMart Retail Analytics Data Mart).

The cluster does not pip-install this package: ``make package`` zips src/store_analytics
into dist/store_analytics.zip, scripts/deploy_artifacts.sh copies it to
/apps/synthmart/python/ and the jobs ship it with ``--py-files``.  setup.py exists for
developer installs (``pip install -e .[dev,local]``), the ``sa-*`` console scripts on the
edge node and the wheel that the PySpark2 notebook kernels install.
"""
import io
import os
import re

from setuptools import find_packages, setup

HERE = os.path.abspath(os.path.dirname(__file__))

# console script name -> module under store_analytics.jobs (each defines main(argv=None))
RUNNERS = (
    ("sa-run-ingestion", "run_ingestion"),
    ("sa-run-staging", "run_staging"),
    ("sa-run-core-build", "run_core_build"),
    ("sa-run-features", "run_features"),
    ("sa-run-scoring", "run_scoring"),
    ("sa-run-marts", "run_marts"),
    ("sa-run-dq", "run_dq"),
    ("sa-run-reports", "run_reports"),
    ("sa-run-heavy-backfill", "run_heavy_backfill"),
    ("sa-run-maintenance", "run_maintenance"),
)


def read_version():
    """Read __version__ without importing the package (pyspark may not be installed)."""
    path = os.path.join(HERE, "src", "store_analytics", "version.py")
    with io.open(path, encoding="utf-8") as handle:
        match = re.search(r"^__version__\s*=\s*[\"']([^\"']+)[\"']", handle.read(), re.MULTILINE)
    if not match:
        raise RuntimeError("cannot find __version__ in %s" % path)
    return match.group(1)


def read_requirements(name):
    requirements = []
    with io.open(os.path.join(HERE, name), encoding="utf-8") as handle:
        for line in handle:
            line = line.split("#", 1)[0].strip()
            if line and not line.startswith(("-r", "--", "-c")):
                requirements.append(line)
    return requirements


def runtime_requirements():
    # pyspark/py4j come from the CDH SPARK2 parcel; a PyPI copy on a gateway host shadows the
    # parcel and breaks the YARN/Hive integration (RDE-655).  Use the "local" extra on laptops.
    return [req for req in read_requirements("requirements.txt")
            if not req.lower().startswith(("pyspark", "py4j"))]


def long_description():
    path = os.path.join(HERE, "README.md")
    if not os.path.exists(path):
        return ""
    with io.open(path, encoding="utf-8") as handle:
        return handle.read()


setup(
    name="synthmart-store-analytics",
    version=read_version(),
    description="SynthMart Retail Analytics Data Mart: Spark/Hive/Impala pipelines on CDH 6.3",
    long_description=long_description(),
    long_description_content_type="text/markdown",
    author="SynthMart Retail Data Engineering",
    author_email="retail-data-eng@synthmart.example",
    url="https://git.synthmart.example/retail-data/store-analytics",
    license="Proprietary",
    package_dir={"": "src"},
    packages=find_packages("src", exclude=("tests", "tests.*")),
    include_package_data=True,
    zip_safe=False,
    python_requires=">=3.6",
    install_requires=runtime_requirements(),
    extras_require={
        "dev": read_requirements("requirements-dev.txt"),
        "local": ["pyspark==2.4.8", "py4j==0.10.7"],
        "reporting": ["openpyxl==3.0.7", "et-xmlfile==1.0.1", "jdcal==1.4.1"],
    },
    entry_points={
        "console_scripts": ["{}=store_analytics.jobs.{}:main".format(script, module) for script, module in RUNNERS]
        + ["sa-spark-conf=store_analytics.common.spark_session:main"],
    },
    classifiers=[
        "Private :: Do Not Upload",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.6",
        "Operating System :: POSIX :: Linux",
        "Topic :: Database",
    ],
)
