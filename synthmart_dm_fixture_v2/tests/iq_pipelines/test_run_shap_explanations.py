import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_shap_explanations as rs
from synthmart.iq_pipelines.schema_constants import IQ_SHAP_COLS


@pytest.fixture
def long_top(spark):
    rows = [
        ("C1", "attrition_gbt", "2025-07-27", 1, "total_bal", 0.123456789),
        ("C1", "attrition_gbt", "2025-07-27", 2, "product_cnt", 0.05),
        ("C1", "attrition_gbt", "2025-07-27", 3, "weird_new_feature", 0.01),
        ("C2", "attrition_gbt", "2025-07-27", 1, "bal_trend_3m", 0.2),
    ]
    return spark.createDataFrame(rows, ["cust_id", "model_nm", "run_date", "k", "feature_nm", "shap_value"])


def test_label_features(long_top):
    out = rs.label_features(long_top)
    names = {r["feature_nm"] for r in out.collect()}
    assert rs.FEATURE_LABELS["total_bal"] in names
    # unlabeled features get an initcap version of the column name
    assert "Weird New Feature" in names


def test_to_wide(long_top):
    wide = rs.to_wide(long_top)
    assert wide.count() == 2
    c1 = wide.where("cust_id = 'C1'").first()
    assert c1["feature_1"] == "total_bal"
    assert c1["shap_1"] == 0.12346
    c2 = wide.where("cust_id = 'C2'").first()
    assert c2["feature_2"] is None


def test_wide_columns_match_iq(long_top):
    wide = rs.to_wide(long_top)
    have = set(wide.columns)
    assert {"feature_1", "shap_1", "feature_3", "shap_3"} <= have
    assert set(c for c in IQ_SHAP_COLS if c.startswith(("feature_", "shap_"))) <= have


def test_unlabeled_features(long_top):
    assert rs.unlabeled_features(long_top) == ["weird_new_feature"]


def test_top_k():
    assert rs.TOP_K == 3
    assert rs.MODEL_NM == "attrition_gbt"


def test_top_feature_frequency(long_top):
    freq = rs.top_feature_frequency(rs.to_wide(long_top))
    got = {r["feature_1"]: (r["cust_cnt"], r["share"]) for r in freq.take(5)}
    assert got == {"total_bal": (1, 0.5), "bal_trend_3m": (1, 0.5)}


def test_sign_mix_prints(long_top, capsys):
    rs.sign_mix(long_top)
    assert "pos_share" in capsys.readouterr().out


def test_feature_labels_are_strings():
    assert all(isinstance(v, str) and v for v in rs.FEATURE_LABELS.values())
