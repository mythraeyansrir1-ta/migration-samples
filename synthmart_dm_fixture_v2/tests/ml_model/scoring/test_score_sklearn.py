import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("pyspark")

from synthmart.ml_model.scoring import score_sklearn as sk
from synthmart.ml_model import config


@pytest.mark.parametrize("p,band", [(0.99, "HIGH"), (config.SCORE_BAND_HIGH, "HIGH"), (0.5, "MEDIUM"),
                                    (config.SCORE_BAND_MED, "MEDIUM"), (0.1, "LOW"), (0.0, "LOW")])
def test_band(p, band):
    assert sk.band(p) == band


def test_summarise_adds_band_and_decile():
    pdf = pd.DataFrame({"sk_score": np.linspace(0.01, 0.99, 50), "segment_cd": ["A", "B"] * 25})
    out = sk.summarise(pdf)
    assert set(out["sk_band"]) == {"HIGH", "MEDIUM", "LOW"}
    assert out["sk_decile"].min() == 1 and out["sk_decile"].max() == 10
    # highest score is decile 1
    assert out.loc[out["sk_score"].idxmax(), "sk_decile"] == 1


def test_psi_vs_spark_same_distribution():
    rng = np.random.RandomState(1)
    a = pd.Series(rng.rand(5000))
    b = pd.Series(rng.rand(5000))
    assert sk.psi_vs_spark(a, b) < 0.01


def test_psi_vs_spark_shifted():
    rng = np.random.RandomState(2)
    a = pd.Series(rng.rand(5000) * 0.5)
    b = pd.Series(rng.rand(5000))
    assert sk.psi_vs_spark(a, b) > config.PSI_ALERT


def test_check_input_nulls():
    pdf = pd.DataFrame({c: [1.0, None] for c in sk.FEATS})
    nulls = sk.check_input(pdf)
    assert (nulls == 0.5).all()


def test_model_file_matches_config():
    assert sk.MODEL_FILE == "models/attrition_rf_v3.pkl"
    assert list(sk.FEATS) == config.spark_model_config.sklearn_feature_cols
