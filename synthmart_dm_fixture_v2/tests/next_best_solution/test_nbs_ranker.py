# learning-to-rank replacement for rank_recommendations (SM-377). Not merged yet.
import pytest

pytest.importorskip("pyspark")
ranker = pytest.importorskip("synthmart.next_best_solution.ranker")


def test_ranker_top_n_default():
    assert ranker.TOP_N == 3


def test_ranker_features():
    assert "affinity" in ranker.FEATURES
