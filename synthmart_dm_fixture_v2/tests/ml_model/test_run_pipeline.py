import pytest

# run_pipeline imports every stage, including the matplotlib/sklearn ones
pytest.importorskip("matplotlib")
pytest.importorskip("sklearn")

from synthmart.ml_model import run_pipeline as rp


def test_default_stages_in_order():
    order = [s for s in rp.STAGE_ORDER if s in rp.DEFAULT_STAGES]
    assert order == rp.DEFAULT_STAGES


def test_training_not_default():
    assert "training" not in rp.DEFAULT_STAGES


def test_parse_args():
    a = rp.parse_args(["--run_date", "2025-06-29"])
    assert a.run_date == "2025-06-29"
