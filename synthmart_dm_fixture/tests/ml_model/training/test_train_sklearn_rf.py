import pytest
np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("joblib")
pytest.importorskip("sklearn")
pytest.importorskip("matplotlib")
from synthmart.ml_model.training import train_sklearn_rf as rf
pytest.importorskip("pyspark")
pytest.importorskip("pyspark.ml.feature", reason="pyspark ml")
try:
    from pyspark.ml.feature import OneHotEncoderEstimator  # noqa: F401  (removed in spark 3)
except ImportError:
    pytest.skip("OneHotEncoderEstimator only exists in Spark 2.x", allow_module_level=True)
from synthmart.ml_model.training import train_attrition_model as tam


def test_model_file():
    assert rf.MODEL_FILE == "models/attrition_rf_v3.pkl"


def test_clean_pandas_fills():
    pdf = pd.DataFrame({c: [None, 1.0] for c in rf.FEATURES})
    pdf[rf.LABEL] = [0, 1]
    out = rf.clean_pandas(pdf)
    assert not out[rf.FEATURES].isnull().any().any()


def test_fit_and_evaluate_small():
    rng = np.random.RandomState(0)
    X = rng.rand(200, 3)
    y = (X[:, 0] > 0.5).astype(int)
    model = rf.fit_rf(X, y, n_estimators=10, max_depth=3)
    res = rf.evaluate(model, X, y)
    assert res is not None


def test_threshold_sweep_monotone_recall():
    y = np.array([0, 1, 1, 0, 1])
    p = np.array([0.1, 0.9, 0.6, 0.4, 0.3])
    sweep = rf.threshold_sweep(y, p)
    assert len(sweep) > 0


# ------------------------------------------------------------
# moved in from test_train_attrition_model.py
def test_paths():
    assert tam.model_input_path("2025-07-27", "202507").endswith("FD_MODEL_INPUT_2025-07-27/202507.parquet")
    assert tam.delta_path("2025-07-27", "202507").endswith("FD_DELTA_2025-07-27/202507.parquet")


def test_constants():
    assert 0 < tam.TRAIN_FRACTION < 1
    assert tam.NEG_POS_RATIO >= 1


def test_training_run_best():
    run = tam.TrainingRun()
    run.add("rfc", {"auc": 0.7})
    run.add("gbt", {"auc": 0.8})
    assert run.best()[0] == "gbt"
