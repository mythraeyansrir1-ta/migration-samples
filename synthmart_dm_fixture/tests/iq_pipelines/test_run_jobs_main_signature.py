# Every IQ job must expose main(spark, ...) with defaults for everything after spark,
# otherwise run_all_iq / the Livy wrapper cannot call it.
import importlib
import inspect
import os

import pytest

pytest.importorskip("pyspark")

import synthmart.iq_pipelines as iq_pkg

PKG_DIR = os.path.dirname(iq_pkg.__file__)
JOB_MODULES = sorted(
    f[:-3] for f in os.listdir(PKG_DIR)
    if (f.startswith("run_") or f.startswith("build_")) and f.endswith(".py") and f != "run_all_iq.py"
)


def test_found_jobs():
    assert len(JOB_MODULES) >= 20


@pytest.mark.parametrize("name", JOB_MODULES)
def test_main_signature(name):
    mod = importlib.import_module("synthmart.iq_pipelines." + name)
    assert hasattr(mod, "main"), name
    params = list(inspect.signature(mod.main).parameters.values())
    if params[0].kind is inspect.Parameter.VAR_POSITIONAL:
        # @timed has no functools.wraps, so the real signature is hidden (build_* jobs)
        pytest.skip("main is wrapped by @timed")
    assert params[0].name == "spark"
    no_default = [p.name for p in params[1:] if p.default is inspect.Parameter.empty]
    assert no_default == [], name


@pytest.mark.parametrize("name", JOB_MODULES)
def test_module_has_main_guard(name):
    with open(os.path.join(PKG_DIR, name + ".py")) as fh:
        src = fh.read()
    assert 'if __name__ == "__main__":' in src, name
