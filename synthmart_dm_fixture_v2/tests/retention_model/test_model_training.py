import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "numpy", "pandas",
    "pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types",
    "pyspark.ml", "pyspark.ml.feature", "pyspark.ml.classification", "pyspark.ml.evaluation",
    "sklearn", "sklearn.metrics", "matplotlib", "matplotlib.pyplot",
    "sparkprofile", "sparkprofile.create_spark_instance",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.Spark_session",
    "synthmart.retention_model.Utils.Plot",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    metrics = mocks["sklearn.metrics"]
    metrics.confusion_matrix.return_value = [[5, 1], [2, 7]]
    metrics.roc_curve.return_value = ([0.0, 1.0], [0.0, 1.0], [0.5])
    metrics.precision_recall_curve.return_value = ([1.0, 0.5], [0.0, 1.0], [0.5])
    metrics.auc.return_value = 0.75
    mod = load_module(rm_file("model_training.py"))
    return mod, mocks


def test_model_class(monkeypatch):
    mod, mocks = _load(monkeypatch)
    for name in ["model_PP", "model_evaluations", "modeling", "shap_modeling", "threshold_sweep", "decile_lift"]:
        assert hasattr(mod.model, name)
    m = mod.model()
    mocks["sparkprofile.create_spark_instance"].generate_spark_instance.assert_called_once_with(
        total_memory=100, total_vcpu=5)
    assert len(m.ccols) == 5 and len(m.ncols) == 25


def test_model_pp_indexers_and_assembler(monkeypatch):
    mod, mocks = _load(monkeypatch)
    m = mod.model()
    df = SparkMock(name="df")
    df.columns = list(m.columns)
    m.model_PP(df, m.ccols, m.ncols)
    si = mocks["pyspark.ml.feature"].StringIndexer
    assert [c[1]["outputCol"] for c in si.call_args_list] == [c + "Index" for c in m.ccols]
    assert all(c[1]["handleInvalid"] == "keep" for c in si.call_args_list)
    va = mocks["pyspark.ml.feature"].VectorAssembler.call_args[1]
    assert va["inputCols"] == [c + "Index" for c in m.ccols] + m.ncols
    assert va["outputCol"] == "features"


def test_confusion_matrix_labels_swapped(monkeypatch):
    mod, mocks = _load(monkeypatch)
    res = mod.model().model_evaluations(SparkMock(name="predictions"), "rfc")
    # TP is taken from cm[0][0] (the label 0 cell), so "TPR" is really the recall of class 0
    assert res["TPR"] == 5 / 6.0
    assert res["FPR"] == 2 / 9.0
