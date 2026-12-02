import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SYNTHMART_CHAIN, SparkMock, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "numpy", "pandas",
    "pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.types",
    "pyspark.ml", "pyspark.ml.classification", "pyspark.ml.feature",
    "shap",
    "sparkprofile", "sparkprofile.create_spark_instance",
    "hive_apply", "hive_apply.orchestrator",
    "lakeio", "lakeio.config", "lakeio.IO",
] + SYNTHMART_CHAIN + [
    "synthmart.retention_model.spark_model_config",
    "synthmart.retention_model.scoring_dataset_noparquets",
    "synthmart.retention_model.model_training",
    "synthmart.retention_model.Utils.Spark_session",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["synthmart.retention_model.spark_model_config"].spark_model_config = real_config_class()
    mocks["lakeio.config"].get_schema.return_value = {"tables": []}
    mod = load_module(rm_file("model_scoring_rfc_shap.py"))
    return mod, mocks


def test_pipeline_shape(monkeypatch):
    mod, mocks = _load(monkeypatch)
    for name in ["get_scoring_set", "preprocess", "score_model", "run_shap", "check_scores", "score_set_batches"]:
        assert hasattr(mod.score_pipeline, name)
    p = mod.score_pipeline()
    mocks["sparkprofile.create_spark_instance"].generate_spark_instance.assert_called_once_with(
        total_memory=300, total_vcpu=50, pyarrow=True)
    # columns[:-1]: cust_key + the 30 model inputs, label dropped
    assert len(p.columns) == 31 and "label" not in p.columns
    assert len(p.score_output_columns) == 38


def test_score_model_writes_final_table_and_risk_map(monkeypatch):
    mod, mocks = _load(monkeypatch)
    p = mod.score_pipeline()
    predictions, Model = p.score_model(SparkMock(name="score_v"), "2025-07-31")
    rfc = mocks["pyspark.ml.classification"].RandomForestClassificationModel
    rfc.load.assert_called_once_with("/tables/SYNTH_MART/RETAIN/ModelObj/model_rfc2025-07-27")
    mocks["pyspark.ml.feature"].Bucketizer.assert_called_once_with(
        splits=[0, 0.5, 0.8, float("Inf")], inputCol="prob1", outputCol="Risk")
    write = mocks["lakeio.IO"].write_hive_table_from_schema
    assert write.call_args[0][1:] == ("synth_mart", "cust_retention_scoring", {"tables": []}, "overwrite")
    udfs = [c[0][0] for c in mocks["pyspark.sql.functions"].udf.call_args_list]
    risk = udfs[1]
    assert [risk(0.0), risk(1.0), risk(2.0)] == ["Low", "Moderate", "High"]
    with pytest.raises(KeyError):      # a null / unexpected bucket blows up the UDF
        risk(3.0)


def test_score_set_batches_stops_at_empty_batch(monkeypatch):
    mod, mocks = _load(monkeypatch)
    p = mod.score_pipeline()
    p.get_scoring_set = MagicMock(name="get_scoring_set")
    p.preprocess = MagicMock(name="preprocess", return_value=SparkMock(name="score_v"))
    p.score_model = MagicMock(name="score_model", return_value=(SparkMock(name="pred"), "MODEL"))
    p.run_shap = MagicMock(name="run_shap")
    batched = p.preprocess.return_value.select.return_value.join.return_value.drop.return_value \
        .filter.return_value.withColumn.return_value.withColumn.return_value.orderBy.return_value
    batched.filter.return_value.count.side_effect = [5, 3, 0, 9]
    p.score_set_batches("2025-07-31", batch=8)
    assert p.run_shap.call_count == 2
    write = mocks["lakeio.IO"].write_hive_table_from_schema
    assert write.call_args[0][1:3] == ("synth_mart", "cust_retention_score_shap")
    assert write.call_args[0][4] == "overwrite"
