import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("pandas")

from synthmart.ml_model.Utils.metrics import ks_statistic, lift_table, confusion_counts


def test_ks_perfect_separation():
    assert ks_statistic([1, 1, 0, 0], [0.9, 0.8, 0.2, 0.1]) == pytest.approx(1.0)


def test_ks_no_positives():
    assert ks_statistic([0, 0, 0], [0.1, 0.2, 0.3]) == 0.0


def test_ks_random_is_small():
    rng = np.random.RandomState(0)
    y = rng.randint(0, 2, 5000)
    s = rng.rand(5000)
    assert ks_statistic(y, s) < 0.05


def test_lift_table_shape():
    y = [1, 0] * 50
    s = np.linspace(1, 0, 100)
    lt = lift_table(y, s)
    assert len(lt) == 10
    assert list(lt["decile"]) == list(range(1, 11))
    assert lt["cust_cnt"].sum() == 100
    assert lt["cum_capture"].iloc[-1] == pytest.approx(1.0)


def test_lift_top_decile():
    y = [1] * 10 + [0] * 90
    s = np.linspace(1, 0, 100)
    lt = lift_table(y, s)
    assert lt.loc[0, "attr_rate"] == 1.0
    assert lt.loc[0, "lift"] == pytest.approx(10.0)


def test_lift_custom_bins():
    lt = lift_table([0, 1, 0, 1], [0.1, 0.9, 0.2, 0.8], n_bins=2)
    assert list(lt["attr_cnt"]) == [2, 0]


def test_confusion_counts():
    c = confusion_counts([1, 1, 0, 0, 1], [1, 0, 0, 1, 1])
    assert c == {"tp": 2, "fp": 1, "fn": 1, "tn": 1}


# def test_ks_matches_scipy():
#     from scipy.stats import ks_2samp   # scipy not on the CI image
#     ...


def test_ks_reversed_scores():
    # a model that ranks backwards still has KS 1.0 (KS ignores direction)
    assert ks_statistic([0, 0, 1, 1], [0.9, 0.8, 0.2, 0.1]) == pytest.approx(1.0)


def test_ks_all_positive():
    assert ks_statistic([1, 1], [0.5, 0.6]) == 0.0


def test_lift_table_columns():
    lt = lift_table([0, 1] * 10, np.linspace(0, 1, 20), n_bins=5)
    assert list(lt.columns) == ["decile", "cust_cnt", "attr_cnt", "min_score", "max_score", "attr_rate", "lift",
                                "cum_capture"]
    assert (lt["min_score"] <= lt["max_score"]).all()


def test_lift_table_no_positives():
    lt = lift_table([0] * 10, np.linspace(0, 1, 10), n_bins=2)
    assert (lt["lift"] == 0.0).all()
    assert (lt["cum_capture"] == 0.0).all()


def test_confusion_counts_all_negative():
    assert confusion_counts([0, 0], [0, 0]) == {"tp": 0, "fp": 0, "fn": 0, "tn": 2}
