"""Import every module under src/ once.

Catches syntax errors and broken intra-repo imports early. Modules that need an optional
package which is not installed on this image (sklearn, matplotlib, joblib, scipy, shap,
whylogs, airflow ...) are skipped, not failed.
"""
import importlib
import os

import pytest

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")

OPTIONAL = {"sklearn", "matplotlib", "joblib", "scipy", "shap", "whylogs", "jaydebeapi", "airflow", "xgboost"}

# exploratory scripts run spark at import time (SparkContext.getOrCreate at module level)
DO_NOT_IMPORT = {
    "synthmart.exploratory_Files.explore_balances",
    # top-level scripts (spark session + Hive reads at import)
    "synthmart.retention_model.model_monitoring",
    "synthmart.retention_model.loadtraindata2table",
}


def _modules():
    out = []
    for dirpath, dirnames, filenames in os.walk(SRC):
        dirnames[:] = sorted(d for d in dirnames if d != "__pycache__")
        for f in sorted(filenames):
            if not f.endswith(".py") or f.startswith("test_"):
                continue
            rel = os.path.relpath(os.path.join(dirpath, f), SRC)[:-3]
            mod = rel.replace(os.sep, ".")
            if mod.endswith(".__init__"):
                mod = mod[: -len(".__init__")]
            out.append(mod)
    return out


MODULES = _modules()


def test_found_modules():
    assert len(MODULES) > 100
    assert "synthmart.iq_pipelines.schema_constants" in MODULES
    assert "hive_apply" in MODULES


@pytest.mark.parametrize("name", MODULES)
def test_import(name, monkeypatch):
    if name in DO_NOT_IMPORT:
        pytest.skip("starts spark at import time")
    pytest.importorskip("pyspark")
    # delete_partitions reads sys.argv[1] at import
    monkeypatch.setattr("sys.argv", ["pytest"])
    try:
        importlib.import_module(name)
    except ModuleNotFoundError as e:
        root = (e.name or "").split(".")[0]
        if root in OPTIONAL:
            pytest.skip("optional dependency missing: %s" % root)
        raise
    except ImportError as e:
        # spark 2 only names (OneHotEncoderEstimator) on a spark 3/4 image
        if "OneHotEncoderEstimator" in str(e):
            pytest.skip("Spark 2 only API")
        raise


def test_package_dirs_have_init():
    missing = []
    for dirpath, dirnames, filenames in os.walk(os.path.join(SRC, "synthmart")):
        if "__pycache__" in dirpath:
            continue
        if any(f.endswith(".py") for f in filenames) and "__init__.py" not in filenames:
            missing.append(os.path.relpath(dirpath, SRC))
    # Scripts/ and exploratory_Files/ are run as files, never imported as packages
    assert set(missing) <= {os.path.join("synthmart", "Scripts"), os.path.join("synthmart", "exploratory_Files")}


def test_version_attr():
    import synthmart
    assert isinstance(synthmart.__version__, str)
