from setuptools import setup, find_packages

with open("requirements.txt") as fh:
    # pyspark is provided by the cluster, don't let pip pull a second copy onto the edge node
    install_requires = [l.strip() for l in fh if l.strip() and not l.startswith("#") and not l.startswith("pyspark")]

setup(
    name="synthmart-retention",
    version="2.4.0",
    description="SynthMart retention (attrition) scoring: features, delta features, RF scoring, SHAP reasons",
    author="SynthMart Data Engineering",
    author_email="synthmart-data-eng@synthcorp.invalid",
    package_dir={"": "src"},
    packages=find_packages(where="src", exclude=["tests", "tests.*"]),
    include_package_data=True,
    package_data={"synthmart": ["retention_model/*.yml", "retention_model/*.csv"]},
    python_requires=">=3.7",
    install_requires=install_requires,
    zip_safe=False,
)
