import logging
import sys
import time
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.features",
    "synthmart.retention_model.delta_features",
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.Impute",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    features_mock = mocks["synthmart.retention_model.features"]
    # wildcard import: these are the names scoring_dataset.py picks up from features.py
    features_mock.__all__ = ["features", "F", "time", "SparkSession"]
    features_mock.F = mocks["pyspark.sql.functions"]
    features_mock.time = time
    features_mock.SparkSession = mocks["pyspark.sql"].SparkSession
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mod = load_module(rm_file("scoring_dataset.py"))
    return mod, mocks


def test_class_and_stages(monkeypatch):
    mod, _ = _load(monkeypatch)
    for name in ["feature_scoringset", "delta_features_scoringset", "Impute_scoringset", "get_scoring_set",
                 "read_stage"]:
        assert hasattr(mod.scoring_set, name)


def test_feature_scoringset_writes_parquet(monkeypatch):
    mod, mocks = _load(monkeypatch)
    s = mod.scoring_set()
    assert s.feature_scoringset("2023-05-31") is None
    n = mocks["synthmart.retention_model.features"].features.return_value
    n.customer_revenue.assert_called_once_with("2023-05-31", purpose="scoring")
    paths = [c[1][0] for c in n.mock_calls if c[0].endswith(".parquet")]
    assert paths == ["/tables/SYNTH_MART/RETAIN/FD_RET_SCORE_2023-05-31/2023-05-31.parquet"]


def test_get_scoring_set_runs_three_stages(monkeypatch):
    mod, mocks = _load(monkeypatch)
    s = mod.scoring_set()
    s.feature_scoringset = MagicMock()
    out = s.get_scoring_set("2023-05-31")
    reads = [c[0][0] for c in s.spark.read.parquet.call_args_list]
    assert reads[-1] == "/tables/SYNTH_MART/RETAIN/FD_RET_SCORE_IMPUTED_2023-05-31/2023-05-31.parquet"
    assert out is s.spark.read.parquet.return_value
    mocks["synthmart.retention_model.Utils.Impute"].impute.assert_called_once()
