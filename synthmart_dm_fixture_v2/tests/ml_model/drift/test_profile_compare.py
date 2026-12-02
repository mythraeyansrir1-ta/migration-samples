import math
import pytest
pytest.importorskip("pyspark")
pytest.importorskip("pandas")
from synthmart.ml_model.drift import profile_compare as pc
from synthmart.ml_model.drift import drift_constants as dc
from synthmart.ml_model.config import spark_model_config


def test_rel_change():
    assert pc.rel_change(100, 110) == pytest.approx(0.1)
    assert pc.rel_change(-100, -50) == pytest.approx(0.5)
    assert pc.rel_change(None, 1) is None
    assert pc.rel_change(0, 0) is None
    assert math.isinf(pc.rel_change(0, 5))


def _p(mean, std=1.0, null_rate=0.0):
    return {"mean": mean, "std": std, "null_rate": null_rate}


def test_compare_statuses():
    base = {"a": _p(100), "b": _p(100), "c": _p(100), "d": _p(100, std=1.0), "e": _p(1, null_rate=0.0), "gone": _p(1)}
    curr = {"a": _p(101), "b": _p(115), "c": _p(140), "d": _p(100, std=2.0), "e": _p(1, null_rate=0.2), "new": _p(1)}
    res = pc.compare(base, curr).set_index("feature_nm")
    assert res.loc["a", "status"] == "OK"
    assert res.loc["b", "status"] == "WARN"
    assert res.loc["c", "status"] == "ALERT"
    assert res.loc["d", "status"] == "WARN"
    assert res.loc["e", "status"] == "ALERT"
    assert res.loc["gone", "missing"] == "curr"
    assert res.loc["new", "missing"] == "base"


def test_quantile_shift():
    base = {"a": {"q": {"p50": 10.0}}, "b": {}}
    curr = {"a": {"q": {"p50": 12.0}}, "b": {"q": {"p50": 1.0}}}
    out = pc.quantile_shift(base, curr)
    assert out["a"] == pytest.approx(0.2)
    assert out["b"] is None


# ------------------------------------------------------------
# moved in from test_drift_constants.py
def test_all_features_flat():
    feats = dc.all_features()
    assert len(feats) == sum(len(v) for v in dc.FEATURE_GROUPS.values())
    assert len(feats) == len(set(feats))


def test_features_exist_in_model():
    assert set(dc.all_features()) <= set(spark_model_config.feature_cols)


def test_excluded_not_profiled():
    assert not set(dc.EXCLUDED) & set(dc.all_features())


def test_thresholds():
    assert dc.MEAN_SHIFT_WARN < dc.MEAN_SHIFT_ALERT
    assert dc.STD_RATIO_WARN > 1


def test_table_and_version():
    assert dc.DRIFT_TABLE.split(".")[0] == "SYNTH_AUDIT"
    assert dc.PROFILE_VERSION == 2
    assert dc.STAT_KEYS[0] == "count"
