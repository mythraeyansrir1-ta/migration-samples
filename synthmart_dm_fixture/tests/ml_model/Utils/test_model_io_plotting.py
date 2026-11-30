import os

import pytest

# model_io needs joblib, plotting needs matplotlib; neither is on the CI image
joblib = pytest.importorskip("joblib")
pytest.importorskip("matplotlib")

from synthmart.ml_model.Utils import model_io, plotting


def test_local_model_path_default():
    assert model_io.local_model_path().endswith(".pkl")


def test_spark_model_dir():
    p = model_io.spark_model_dir("rfc", "2025-07-27")
    assert p.endswith("model_rfc2025-07-27")


def test_save_and_load_roundtrip(tmp_path):
    p = str(tmp_path / "m.pkl")
    model_io.save_sklearn_model({"a": 1}, path=p, meta={"v": 1})
    assert model_io.load_sklearn_model(p) == {"a": 1}


def test_feature_importance_plot(tmp_path):
    p = str(tmp_path / "imp.png")
    plotting.save_feature_importance(["a", "b"], [0.7, 0.3], p)
    assert os.path.exists(p)
