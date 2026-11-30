# XGBoost challenger model - parked after the 2025 model review, module was never merged.
import pytest

xgb_scoring = pytest.importorskip("synthmart.ml_model.scoring.score_xgb")


def test_xgb_model_path():
    assert xgb_scoring.MODEL_FILE.endswith(".json")


def test_xgb_scores_between_0_and_1():
    import numpy as np
    p = xgb_scoring.predict(np.zeros((3, 10)))
    assert ((p >= 0) & (p <= 1)).all()
