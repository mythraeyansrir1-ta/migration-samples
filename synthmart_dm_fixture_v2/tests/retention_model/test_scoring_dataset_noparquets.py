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

BUILDERS = ["bsb_customers", "customer_address_change", "customer_callcount", "customer_dep_sav_tm_attr",
            "customer_digital", "customer_dpst_trans", "customer_loan_balances", "customer_merchant",
            "customer_otherattribute", "customer_snapshotattribute", "customer_attribute", "customer_lastcr"]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    features_mock = mocks["synthmart.retention_model.features"]
    features_mock.__all__ = ["features", "F", "time", "logging", "SparkSession"]
    features_mock.F = mocks["pyspark.sql.functions"]
    features_mock.time = time
    features_mock.logging = logging
    features_mock.SparkSession = mocks["pyspark.sql"].SparkSession
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mod = load_module(rm_file("scoring_dataset_noparquets.py"))
    return mod, mocks


def test_feature_scoringset_in_memory(monkeypatch):
    mod, mocks = _load(monkeypatch)
    assert hasattr(mod.scoring_dataset, "feature_counts")
    spark = SparkMock(name="spark")
    out = mod.scoring_dataset(spark).feature_scoringset("2025-07-31")
    n = mocks["synthmart.retention_model.features"].features.return_value
    for b in BUILDERS:
        getattr(n, b).assert_called_once_with("2025-07-31")
    n.customer_revenue.assert_called_once_with("2025-07-31", purpose="scoring")
    delta = mocks["synthmart.retention_model.delta_features"].create_delta_features
    impute = mocks["synthmart.retention_model.Utils.Impute"].impute
    assert delta.call_args[0][1] == "2025-07-31"
    impute.assert_called_once_with(delta.return_value)
    assert out is impute.return_value
    # nothing written in the scoring path
    assert not [c for c in n.mock_calls if c[0].endswith(".parquet")]


def test_twelve_inner_joins_on_cust_key(monkeypatch):
    mod, mocks = _load(monkeypatch)
    mod.scoring_dataset(SparkMock(name="spark")).feature_scoringset("2025-07-31")
    n = mocks["synthmart.retention_model.features"].features.return_value
    joins = [c for c in n.mock_calls if c[0].endswith(".join")]
    assert len(joins) == 12
    assert all(c[1][1:] == ("cust_key", "inner") for c in joins)
