import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "pyspark", "pyspark.sql", "pyspark.sql.functions",
    "pyspark.ml", "pyspark.ml.classification", "pyspark.ml.evaluation", "pyspark.ml.tuning",
    "sparkprofile", "sparkprofile.create_spark_instance",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.model_training",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    builder = mocks["pyspark.ml.tuning"].ParamGridBuilder.return_value
    builder.addGrid.return_value = builder
    mod = load_module(rm_file("hyperparameter_tuning.py"))
    return mod, mocks, builder


@pytest.mark.parametrize("model_name,clf,grid", [
    ("rfc", "RandomForestClassifier", [("maxDepth", [4, 8, 10, 12, 16]), ("maxBins", [32, 64, 80, 96, 108]),
                                       ("numTrees", [180, 200, 360, 540, 720])]),
    ("gbt", "GBTClassifier", [("maxDepth", [4, 6, 8, 10]), ("maxBins", [24, 48, 56, 64, 80]),
                              ("maxIter", [80, 100, 120, 200])]),
])
def test_grid_and_cross_validator(monkeypatch, model_name, clf, grid):
    mod, mocks, builder = _load(monkeypatch)
    h = mod.HPT()
    h.hyperparamtuning("2025-08-01", model_name)
    est = getattr(mocks["pyspark.ml.classification"], clf).return_value
    assert builder.addGrid.call_args_list == [((getattr(est, p), v),) for p, v in grid]
    cv = mocks["pyspark.ml.tuning"].CrossValidator
    assert cv.call_args[1]["numFolds"] == 5
    reads = [c[0][0] for c in h.spark.read.parquet.call_args_list]
    assert reads == ["/tables/SYNTH_MART/RETAIN/FD_RET_IMPUTED_model_dataset_2025-08-01/train.parquet",
                     "/tables/SYNTH_MART/RETAIN/FD_RET_IMPUTED_model_dataset_2025-08-01/test.parquet"]


def test_two_space_indentation():
    src = open(rm_file("hyperparameter_tuning.py")).read()
    assert "\n  def hyperparamtuning(self, date, model_name):" in src
