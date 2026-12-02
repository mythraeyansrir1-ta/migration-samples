import math

import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("pandas")

from synthmart.ml_model.Utils.metrics import psi, safe_div, gini_from_auc


def test_psi_identical_is_zero():
    e = [0.1] * 10
    assert psi(e, e) == pytest.approx(0.0)


def test_psi_known_value():
    e = [0.5, 0.5]
    a = [0.25, 0.75]
    expected = (0.25 - 0.5) * math.log(0.25 / 0.5) + (0.75 - 0.5) * math.log(0.75 / 0.5)
    assert psi(e, a) == pytest.approx(expected)


def test_psi_symmetric():
    e = [0.2, 0.3, 0.5]
    a = [0.3, 0.3, 0.4]
    assert psi(e, a) == pytest.approx(psi(a, e))


def test_psi_zero_bins_use_floor():
    # empty bin would be log(0); eps floor keeps it finite
    v = psi([0.5, 0.5, 0.0], [0.4, 0.4, 0.2])
    assert np.isfinite(v)
    assert v > 0.25   # an empty baseline bin getting 20% is a big shift


def test_psi_thresholds_from_config():
    from synthmart.ml_model import config
    small = psi([0.25] * 4, [0.24, 0.26, 0.25, 0.25])
    assert small < config.PSI_WARN


def test_psi_custom_eps():
    assert psi([0.0, 1.0], [0.0, 1.0], eps=1e-6) == pytest.approx(0.0)


def test_safe_div():
    assert safe_div(1, 4) == 0.25
    assert safe_div(1, 0) == 0.0
    assert safe_div(1, None, default=-1) == -1
    assert safe_div("x", 2, default=9) == 9


def test_gini():
    assert gini_from_auc(0.5) == 0.0
    assert gini_from_auc(0.75) == pytest.approx(0.5)
    assert gini_from_auc("0.9") == pytest.approx(0.8)


def test_psi_grows_with_shift():
    base = [0.25, 0.25, 0.25, 0.25]
    small = psi(base, [0.3, 0.25, 0.25, 0.2])
    big = psi(base, [0.7, 0.1, 0.1, 0.1])
    assert 0 < small < big


def test_psi_lists_and_arrays_same():
    e = [0.1, 0.2, 0.7]
    a = [0.2, 0.2, 0.6]
    assert psi(e, a) == pytest.approx(psi(np.array(e), np.array(a)))


def test_psi_alert_band_matches_config():
    from synthmart.ml_model import config
    v = psi([0.5, 0.5], [0.1, 0.9])
    assert v > config.PSI_ALERT


# def test_psi_matches_monitoring_job(spark):
#     # stability.score_psi needs model input parquet on hdfs
#     pass
