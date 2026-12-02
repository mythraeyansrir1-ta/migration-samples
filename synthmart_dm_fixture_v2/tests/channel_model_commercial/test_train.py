import pytest
np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")
pytest.importorskip("matplotlib")
from synthmart.channel_model_commercial import train as tr
from synthmart.channel_model_commercial.config import cfg
from synthmart.channel_model_commercial import score as sc
from synthmart.channel_model_commercial import run_monthly as rm


def _pdf(n=200, seed=1):
    rng = np.random.RandomState(seed)
    df = pd.DataFrame({c: rng.poisson(3, n) for c in cfg.feature_cols})
    df["label"] = rng.randint(0, 4, n)
    return df


def test_param_grid_size():
    n = 1
    for v in tr.PARAM_GRID.values():
        n *= len(v)
    assert n == 8


def test_hybrid_model_fit_predict():
    pdf = _pdf()
    m = tr.HybridChannelModel(cfg.feature_cols, gbt_params={"n_estimators": 10, "max_depth": 2})
    m.fit(pdf)
    assert m.trained_on == len(pdf)
    out = m.predict(pdf.head(5))
    assert len(out) == 5
    for label, prob, source in out:
        assert source in ("MODEL", "RULE")


def test_rules_only_baseline():
    pdf = _pdf(50)
    res = tr.rules_only_baseline(pdf)
    assert res is not None


# ------------------------------------------------------------
# moved in from test_score.py
def test_score_table():
    assert sc.SCORE_TABLE.endswith("mart_channel_pref_commercial")


def test_result_schema():
    assert sc.RESULT_SCHEMA.fieldNames()[:2] == ["cust_id", "pref_channel"]


def test_chunk_rows():
    assert sc.CHUNK_ROWS == 200000


# def test_score_main_local(spark):
#     sc.main(spark, period="202507", model_path="models/channel_comm_test.pkl")


# ------------------------------------------------------------
# moved in from test_run_monthly.py
@pytest.mark.parametrize("period,expected", [("202503", True), ("202506", True), ("202507", False), ("202512", True)])
def test_should_train(period, expected):
    assert rm.should_train(period) is expected


def test_force_train():
    assert rm.should_train("202507", force=True)


def test_parse_args():
    a = rm.parse_args(["--period", "202506", "--skip", "eda"])
    assert a.period == "202506"
    assert a.skip == ["eda"]
    assert a.train is False


def test_status_file(tmp_path):
    p = rm.write_status_file({"features": True, "train": False}, "202507", out_dir=str(tmp_path))
    assert open(p).read() == "features=OK\ntrain=FAILED\n"
