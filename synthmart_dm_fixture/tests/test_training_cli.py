import sys
import types

import pytest

pytest.importorskip("pyspark")

from synthmart import training
from synthmart import scoring
from synthmart.ml_model import config


def test_parse_args_defaults():
    a = training.parse_args([])
    assert a.model_name == "attrition"
    assert a.submodule is None
    assert a.run_date == config.run_date
    assert a.total_memory == config.memory and a.total_vcpu == config.vcpu


def test_parse_args_livy_style():
    a = training.parse_args(["--model_name", "attrition_ovr", "--total_memory", "64", "--total_vcpu", "2"])
    assert a.model_name == "attrition_ovr"
    assert a.total_memory == 64


def test_model_defaults_point_at_known_submodules():
    assert set(training.MODEL_DEFAULTS.values()) <= set(training.TRAINING_MODULES)


def test_training_modules_are_dotted_paths():
    for name, mod in training.TRAINING_MODULES.items():
        assert mod == "synthmart.ml_model.training." + name


def test_resolve_unknown_raises():
    with pytest.raises(SystemExit):
        training.resolve("attrition", "train_xgboost")
    with pytest.raises(SystemExit):
        training.resolve("no_such_model", None)


def test_resolve_uses_default(monkeypatch):
    fake = types.ModuleType("synthmart.ml_model.training.train_ovr")
    monkeypatch.setitem(sys.modules, "synthmart.ml_model.training.train_ovr", fake)
    assert training.resolve("attrition_ovr", None) is fake


def test_check_run_date():
    assert training.check_run_date(config.spark_model_config.dates[-1]) is True
    assert training.check_run_date("2025-07-15") is False


def test_main_wires_session_and_module(monkeypatch):
    calls = {}

    class _Spark(object):
        def stop(self):
            calls["stopped"] = True

    fake = types.SimpleNamespace(__name__="fake_train", main=lambda spark, run_date=None: calls.setdefault("rd", run_date))
    monkeypatch.setattr(training, "resolve", lambda m, s: fake)
    monkeypatch.setattr(training, "generate_spark_instance",
                        lambda total_memory, total_vcpu, app_name: calls.setdefault("app", app_name) and _Spark())
    training.main(["--run_date", "2025-06-29"])
    assert calls["rd"] == "2025-06-29"
    assert calls["app"] == "synthmart-train-attrition"
    assert calls["stopped"]


def test_scoring_modules():
    for name, mod in scoring.SCORING_MODULES.items():
        assert mod == "synthmart.ml_model.scoring." + name


def test_scoring_describe():
    args = types.SimpleNamespace(model_name="attrition", submodule="score_shap", run_date="2025-07-27",
                                 total_memory=10, total_vcpu=2)
    assert scoring.describe(args) == "model=attrition submodule=score_shap run_date=2025-07-27 mem=10 vcpu=2"


def test_scoring_pipeline_ok_missing_path(tmp_path, spark):
    # nothing saved there -> False, no exception (spark session fixture makes PipelineModel.load usable)
    assert scoring.pipeline_ok(str(tmp_path / "no_pipeline")) is False


def test_scoring_main_rejects_bad_submodule():
    with pytest.raises(SystemExit):
        scoring.main(["--submodule", "score_magic"])


def test_scoring_main_exits_without_pipeline(monkeypatch):
    stopped = []

    class _Spark(object):
        def stop(self):
            stopped.append(1)

    monkeypatch.setattr(scoring, "generate_spark_instance", lambda **kw: _Spark())
    monkeypatch.setattr(scoring, "pipeline_ok", lambda path: False)
    with pytest.raises(SystemExit) as e:
        scoring.main(["--submodule", "score_attrition"])
    assert e.value.code == 2
    assert stopped == [1]
