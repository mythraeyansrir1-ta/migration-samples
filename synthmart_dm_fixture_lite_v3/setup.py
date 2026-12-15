import os

from setuptools import setup, find_packages

here = os.path.abspath(os.path.dirname(__file__))

with open(os.path.join(here, "VERSION")) as fh:
    version = fh.read().strip()

model_name = "synth_attrition_rfc"  # keep in sync with MODEL_NAME in the Makefile

with open(os.path.join(here, "requirements.txt")) as fh:
    # pyspark is provided by the cluster, don't let pip pull a second copy onto the edge node
    install_requires = [l.strip() for l in fh if l.strip() and not l.startswith("#") and not l.startswith("pyspark")]

# with open(os.path.join(here, "README.md")) as fh:
#     long_description = fh.read()

setup(
    name="synthmart",
    version=version,
    description="SynthMart data mart jobs: stage/core loads, features, attrition model, IQ loads",
    long_description="See README.md (model: %s)" % model_name,
    author="SynthMart Data Engineering",
    author_email="synthmart-data-eng@synthcorp.invalid",
    url="https://git.synthcorp.invalid/synthmart/synthmart_dm",
    package_dir={"": "src"},
    packages=find_packages(where="src", exclude=["legacy", "legacy.*", "tests", "tests.*"]),
    py_modules=["hive_apply", "sparkprofile", "lakeio"],
    include_package_data=True,
    package_data={"synthmart": ["*.yaml", "*.yml"]},
    python_requires=">=3.7",
    install_requires=install_requires,
    extras_require={
        "dev": ["pytest", "pytest-cov", "flake8", "sphinx"],
        "explain": ["shap"],
    },
    entry_points={
        "console_scripts": [
            "synthmart-train=synthmart.ml_model.train_attrition_model:main",
            "synthmart-score=synthmart.ml_model.score_attrition:main",
        ],
    },
    zip_safe=False,
)
