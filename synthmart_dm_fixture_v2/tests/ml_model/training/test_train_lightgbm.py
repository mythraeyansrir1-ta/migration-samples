# lightgbm trial from the 2024 hackathon; the training module never made it into the repo.
import pytest

lgb_train = pytest.importorskip("synthmart.ml_model.training.train_lightgbm")


def test_params_have_seed():
    assert "seed" in lgb_train.LGB_PARAMS


# def test_lightgbm_beats_rf():
#     assert lgb_train.main(None)["auc"] > 0.8
