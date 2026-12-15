"""ml_model: config, ml_utils dates/metrics, monitoring PSI + ProfileCollector.

sklearn / shap / whylogs / matplotlib are only on the edge node image, those tests skip elsewhere.
"""
import os
import json
import math

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")

from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model import ml_utils as mu
from synthmart.ml_model import monitoring as mon


# ------------------------------------------------------------------ config

def test_session_sizing_is_module_level():
    # ml_utils.session_init() reads these two
    assert isinstance(config.memory, int) and config.memory > 0
    assert isinstance(config.vcpu, int) and config.vcpu > 0


def test_feature_cols():
    cols = spark_model_config.feature_cols
    assert len(cols) >= 100
    assert len(cols) == len(set(cols)), "duplicate feature names"
    assert spark_model_config.label_col not in cols
    assert spark_model_config.key_col == "cust_id"
    assert spark_model_config.key_col not in cols
    # print(sorted(cols))


def test_model_paths():
    c = spark_model_config
    assert c.model_path == "/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2025-07-27"
    assert c.gbt_model_path.endswith("model_gbt2025-07-27")
    assert c.pipeline_path.endswith("pipeline_2025-07-27")
    assert c.sklearn_model_file == "models/attrition_rf_v3.pkl"
    assert config.scores_table == "SYNTH_MART.mart_attrition_scores"


# ------------------------------------------------------------------ ml_utils dates / paths

def test_periods():
    assert mu.to_period("2025-07-27") == "202507"
    assert mu.prior_period("202501") == "202412"
    assert mu.prior_period("202507", 3) == "202504"
    assert mu.next_period("202511", 3) == "202602"
    assert mu.periods_back("202502", 3) == ["202502", "202501", "202412"]


@pytest.mark.parametrize("period,me,sunday", [
    ("202507", "2025-07-31", "2025-07-27"),
    ("202506", "2025-06-30", "2025-06-29"),
    ("202402", "2024-02-29", "2024-02-25"),
])
def test_month_end_and_last_sunday(period, me, sunday):
    assert mu.month_end(period) == me
    assert mu.last_sunday(period) == sunday


def test_paths_follow_the_pattern():
    assert mu.scores_path("2025-07-27") == "/tables/SYNTH_MART/SCORES/FD_SCORES_2025-07-27/202507.parquet"
    assert mu.build_parquet_path("SHAP", "2025-07-27", "202507") == mu.shap_path("2025-07-27")
    assert mu.spark_model_dir("gbt", "2025-07-27") == spark_model_config.gbt_model_path
    assert mu.spark_model_dir("pipeline", "2025-07-27") == spark_model_config.pipeline_path


# ------------------------------------------------------------------ ml_utils metrics

def test_ks_perfect_and_random():
    y = [1, 1, 1, 0, 0, 0]
    assert mu.ks_statistic(y, [0.9, 0.8, 0.7, 0.3, 0.2, 0.1]) == pytest.approx(1.0)
    assert mu.ks_statistic([0, 0, 0], [0.1, 0.2, 0.3]) == 0.0


def test_lift_table_shape():
    rng = np.random.RandomState(7)
    s = rng.rand(1000)
    y = (rng.rand(1000) < s).astype(int)
    lt = mu.lift_table(y, s)
    assert list(lt["decile"]) == list(range(1, 11))
    assert lt["cust_cnt"].sum() == 1000
    assert lt["cum_capture"].iloc[-1] == pytest.approx(1.0)
    # top decile should beat the bottom one with this toy data
    assert lt["lift"].iloc[0] > lt["lift"].iloc[-1]


def test_psi_identical_is_zero():
    e = [0.1] * 10
    assert mu.psi(e, e) == pytest.approx(0.0)


def test_psi_known_value():
    e = [0.5, 0.5]
    a = [0.25, 0.75]
    expected = (0.25 - 0.5) * math.log(0.25 / 0.5) + (0.75 - 0.5) * math.log(0.75 / 0.5)
    assert mu.psi(e, a) == pytest.approx(expected)
    # empty bins are floored, not infinite
    assert math.isfinite(mu.psi([0.5, 0.5, 0.0], [0.4, 0.4, 0.2]))


# ------------------------------------------------------------------ monitoring

@pytest.mark.parametrize("v,s", [(None, "NA"), (float("nan"), "NA"), (0.01, "OK"), (0.12, "WARN"), (0.4, "ALERT")])
def test_psi_status(v, s):
    assert mon.status(v) == s


def test_partition_stats_and_profile_collector(in_tmp):
    feats = ["total_bal", "bureau_score"]
    part1 = list(mon.partition_stats(feats)(iter([{"total_bal": 10.0, "bureau_score": 700},
                                                  {"total_bal": None, "bureau_score": 650}])))
    part2 = list(mon.partition_stats(feats)(iter([{"total_bal": 30.0, "bureau_score": None}])))
    pc = mon.ProfileCollector("balances", feats)
    pc.collect(part1 + part2)
    prof = pc.profile("total_bal")
    assert prof["count"] == 2 and prof["mean"] == pytest.approx(20.0)
    assert prof["min"] == 10.0 and prof["max"] == 30.0
    assert prof["null_rate"] == pytest.approx(1 / 3.0)
    path = pc.persist(run_date="2025-07-27")
    with open(path) as fh:
        saved = json.load(fh)
    assert saved["bureau_score"]["count"] == 2
    assert pc.n_parts == 2


@pytest.mark.spark
def test_auc_rank_sum_matches_pairs(spark):
    df = spark.createDataFrame([(0.9, 1), (0.8, 0), (0.7, 1), (0.1, 0)], "score double, actual int")
    # 4 pos/neg pairs, 3 ordered correctly
    assert mon.auc_rank_sum(df) == pytest.approx(0.75)
    assert len(df.collect()) == 4


# ------------------------------------------------------------------ optional libs

def test_sklearn_model_roundtrip(in_tmp):
    sk = pytest.importorskip("sklearn.ensemble")
    X = np.array([[0, 1], [1, 0], [1, 1], [0, 0]] * 5)
    y = np.array([1, 0, 1, 0] * 5)
    m = sk.RandomForestClassifier(n_estimators=5, random_state=1).fit(X, y)
    p = mu.save_sklearn_model(m, "models/test_rf.pkl", meta={"auc": 1.0})
    back = mu.load_sklearn_model(p)
    assert (back.predict(X) == m.predict(X)).all()
    assert mu.read_model_meta(p)["auc"] == 1.0


def test_psi_bars_plot(in_tmp):
    pytest.importorskip("matplotlib")
    p = mu.save_psi_bars(["a", "b"], [0.05, 0.3], "output/plots/psi.png")
    assert os.path.exists(p)


def test_shap_and_whylogs_available():
    pytest.importorskip("shap")
    pytest.importorskip("whylogs")
    assert mon.why is not None
