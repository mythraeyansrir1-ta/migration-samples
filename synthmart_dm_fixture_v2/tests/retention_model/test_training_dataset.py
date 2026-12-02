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
    "pyspark.sql.types",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.features",
    "synthmart.retention_model.delta_features",
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.Utils.Impute",
    "synthmart.retention_model.Utils.Session_init",
    "synthmart.retention_model.Utils.Spark_session",
]

STAGES = ["feature_trainingset", "delta_features_trainingset", "Impute_trainingset", "featureset_sampling",
          "trainmodel_sampling", "train_test_split", "label_distribution"]
DATE = "2025-08-05"
BASE = "/tables/SYNTH_MART/RETAIN/"


def _load(monkeypatch, filename="training_dataset.py"):
    mocks = install_mocks(monkeypatch, _MOCKED)
    smb_mock = mocks["synthmart"]
    rm_mock = mocks["synthmart.retention_model"]
    smb_mock.retention_model = rm_mock
    features_mock = mocks["synthmart.retention_model.features"]
    rm_mock.features = features_mock
    # training_dataset_ingest does "from synthmart.retention_model.features import *"
    features_mock.__all__ = ["features", "F", "time", "logging"]
    features_mock.F = mocks["pyspark.sql.functions"]
    features_mock.time = time
    features_mock.logging = logging
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mocks["synthmart.retention_model.Utils.Session_init"].session_init.return_value = SparkMock(name="spark")
    mod = load_module(rm_file(filename))
    return mod, mocks


def _parquet_paths(mock):
    return [c[1][0] for c in mock.mock_calls if c[0].endswith(".parquet")]


@pytest.mark.parametrize("filename", ["training_dataset.py", "training_dataset_ingest.py"])
@pytest.mark.parametrize("stage", STAGES)
def test_stage_exists(monkeypatch, filename, stage):
    mod, _ = _load(monkeypatch, filename)
    assert hasattr(mod.training_set, stage)


def test_init(monkeypatch):
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    assert t.dates == ["2025-08-01", "2025-07-01", "2025-06-01", "2025-05-01", "2025-04-01", "2025-03-01"]
    assert "target_label" in t.columns
    assert t.spark is mocks["synthmart.retention_model.Utils.Session_init"].session_init.return_value
    assert t._path("FD_RET", DATE, "2025-08-01") == BASE + "FD_RET_2025-08-05/2025-08-01.parquet"


def test_feature_trainingset_builds_13_frames_per_date(monkeypatch):
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    t.dates = ["2025-08-01", "2025-07-01"]
    t.feature_trainingset(DATE)
    n = mocks["synthmart.retention_model.features"].features.return_value
    mocks["synthmart.retention_model.features"].features.assert_called_once_with(t.spark)
    for builder in ["bsb_customers", "customer_address_change", "customer_revenue", "customer_lastcr"]:
        assert [c[0] for c in getattr(n, builder).call_args_list] == [("2025-08-01",), ("2025-07-01",)]
    paths = _parquet_paths(mocks["synthmart.retention_model.features"].features)
    assert paths == [BASE + "FD_RET_2025-08-05/2025-08-01.parquet", BASE + "FD_RET_2025-08-05/2025-07-01.parquet"]
    assert n._cache.clear.call_count == 2
    assert n.preprocess._cache.clear.call_count == 2


def test_delta_and_impute_stages(monkeypatch):
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    t.delta_features_trainingset(DATE)
    t.Impute_trainingset(DATE)
    delta = mocks["synthmart.retention_model.delta_features"].create_delta_features
    assert [c[0][1] for c in delta.call_args_list] == t.dates
    assert _parquet_paths(delta)[0] == BASE + "FD_RET_ADDEDDELTA_2025-08-05/2025-08-01.parquet"
    impute = mocks["synthmart.retention_model.Utils.Impute"].impute
    assert impute.call_count == 6
    assert _parquet_paths(impute)[-1] == BASE + "FD_RET_IMPUTED_2025-08-05/2025-03-01.parquet"


def _sampling_frame(t, counts):
    data = t.spark.read.parquet.return_value.join.return_value.filter.return_value.drop.return_value
    data.groupBy.return_value.count.return_value.collect.return_value = counts
    return data


def test_featureset_sampling_fraction(monkeypatch):
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    t.dates = ["2025-08-01"]
    data = _sampling_frame(t, [[1, 10], [0, 100]])
    t.featureset_sampling(DATE)
    data.filter.return_value.sample.assert_called_once_with(False, 0.2, 42)


def test_featureset_sampling_relies_on_collect_order(monkeypatch):
    # label1 = collect()[0][1]: when label 0 comes back first the fraction is upside down
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    t.dates = ["2025-08-01"]
    data = _sampling_frame(t, [[0, 100], [1, 10]])
    t.featureset_sampling(DATE)
    data.filter.return_value.sample.assert_called_once_with(False, 20.0, 42)


def test_trainmodel_sampling_and_split(monkeypatch):
    mod, mocks = _load(monkeypatch)
    t = mod.training_set()
    train, test = SparkMock(name="train"), SparkMock(name="test")
    data = t.spark.read.parquet.return_value
    data.filter.return_value.union.return_value.withColumnRenamed.return_value.randomSplit.return_value = [train, test]
    t.trainmodel_sampling(DATE)
    t.train_test_split(DATE)
    data.filter.return_value.union.return_value.withColumnRenamed.assert_called_with("target_label", "label")
    data.filter.return_value.union.return_value.withColumnRenamed.return_value.randomSplit.assert_called_once_with(
        [0.8, 0.2], seed=42)
    assert _parquet_paths(train) == [BASE + "FD_RET_IMPUTED_model_dataset_2025-08-05/train.parquet"]
    assert _parquet_paths(test) == [BASE + "FD_RET_IMPUTED_model_dataset_2025-08-05/test.parquet"]
    reads = [c[0][0] for c in t.spark.read.parquet.call_args_list]
    assert BASE + "FD_RET_IMPUTED_validation_2025-08-05/valid_10.parquet" in reads


def test_ingest_copy_repartitions_and_writes_labels(monkeypatch):
    mod, mocks = _load(monkeypatch, "training_dataset_ingest.py")
    t = mod.training_set()
    t.dates = ["2025-08-01"]
    t.feature_trainingset(DATE)
    calls = mocks["synthmart.retention_model.features"].features.mock_calls
    assert any(c[0].endswith(".repartition") and c[1] == (20,) for c in calls)
    assert BASE + "FD_RET_LABELS_2025-08-05/2025-08-01.parquet" in _parquet_paths(
        mocks["synthmart.retention_model.features"].features)
