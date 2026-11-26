import pytest

from synthmart.scoring import score_calibration as sc


def test_sigmoid_logit_roundtrip():
    assert sc.sigmoid(0) == 0.5
    assert sc.sigmoid(sc.logit(0.2)) == pytest.approx(0.2)
    assert sc.sigmoid(-1000) == pytest.approx(0.0)


def test_platt_moves_towards_observed_rate():
    scores = [0.5] * 100
    labels = [1] * 20 + [0] * 80
    a, b = sc.fit_platt(scores, labels, iterations=2000, learning_rate=0.5)
    assert sc.apply_platt(0.5, a, b) == pytest.approx(0.2, abs=0.01)


def test_brier_and_table():
    assert sc.brier_score([1.0, 0.0], [1, 0]) == 0.0
    table = sc.calibration_table([0.05, 0.07, 0.95], [0, 1, 1], bins=10)
    assert table[0] == (0, pytest.approx(0.06), 0.5, 2)
    assert table[-1][0] == 9
