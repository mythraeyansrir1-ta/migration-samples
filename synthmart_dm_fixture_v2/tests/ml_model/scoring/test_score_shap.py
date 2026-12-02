import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("pandas")
pytest.importorskip("pyspark")

# score_shap guards `import shap`, so the pure helpers are testable without it
from synthmart.ml_model.scoring import score_shap as ss

FEATS = ["total_bal", "product_cnt", "bureau_score", "utilization_pct"]
VALUES = np.array([
    [0.30, -0.10, 0.05, 0.20],
    [-0.20, -0.10, -0.05, -0.01],
    [0.00, 0.40, 0.10, 0.10],
])


def test_shap_path():
    assert ss.shap_path("2025-07-27", "202507") == "/tables/SYNTH_MART/SHAP/FD_SHAP_2025-07-27/202507.parquet"


def test_top_n_reasons_positive_only():
    rows = ss.top_n_reasons(["C1", "C2", "C3"], VALUES, FEATS, n=3)
    c1 = [r for r in rows if r[0] == "C1"]
    assert [r[1] for r in c1] == ["total_bal", "utilization_pct", "bureau_score"]
    assert [r[3] for r in c1] == [1, 2, 3]
    # C2 has nothing pushing the score up
    assert not [r for r in rows if r[0] == "C2"]


def test_top_n_reasons_tie_order():
    rows = ss.top_n_reasons(["C3"], VALUES[2:], FEATS, n=3)
    assert rows[0][1] == "product_cnt"
    assert len(rows) == 3


def test_validate_rows():
    rows = ss.top_n_reasons(["C1", "C2", "C3"], VALUES, FEATS, n=3)
    assert ss.validate_rows(rows, 3) == (1, 0)


def test_reason_summary_counts_rank_one():
    rows = ss.top_n_reasons(["C1", "C2", "C3"], VALUES, FEATS, n=2)
    counts = ss.reason_summary(rows)
    assert dict(counts) == {"total_bal": 1, "product_cnt": 1}


def test_negative_reasons():
    rows = ss.negative_reasons(["C1", "C2"], VALUES[:2], FEATS, n=2)
    assert rows[0] == ("C1", "product_cnt", -0.1, 1)
    assert [r[1] for r in rows if r[0] == "C2"] == ["total_bal", "product_cnt"]


def test_reason_concentration():
    assert ss.reason_concentration({"a": 10}) == 1.0
    assert ss.reason_concentration({"a": 5, "b": 5}) == 0.5


def test_reason_text_rows():
    out = ss.reason_text_rows([("C1", "total_bal", 0.1234567, 1), ("C1", "mystery", 0.1, 2)])
    assert out[0]["reason_text"] == ss.REASON_TEXT["total_bal"]
    assert out[0]["shap_value"] == 0.123457
    assert out[1]["reason_text"] == "mystery"


def test_top_n_respects_n():
    rows = ss.top_n_reasons(["C1"], VALUES[:1], FEATS, n=1)
    assert rows == [("C1", "total_bal", 0.3, 1)]


def test_validate_rows_detects_gap():
    rows = [("C1", "a", 0.1, 1), ("C1", "b", 0.05, 3)]
    assert ss.validate_rows(rows, 1) == (0, 1)


def test_reason_text_covers_sklearn_features():
    missing = [f for f in ss.FEATURES if f not in ss.REASON_TEXT]
    # new features show the raw column name in the RM screen; keep the list short
    assert len(missing) <= 3


def test_chunking_constants():
    assert ss.CHUNK < ss.MAX_CUSTOMERS
    assert ss.TOP_N == 5
    assert set(ss.BANDS_TO_EXPLAIN) <= {"HIGH", "MEDIUM", "LOW"}


def test_explain_one_needs_model():
    # explain_one wraps a fitted tree model; with no shap installed it should fail loudly, not silently
    with pytest.raises(Exception):
        ss.explain_one(None, VALUES[0], FEATS)
