import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines import run_nbs_recommendations as nbs


@pytest.fixture
def exploded(spark):
    rows = [
        ("C1", "CARD", 0.5, "R07"),
        ("C1", "CARD", 0.5, "R01"),
        ("C1", "CARD", 0.5, "R99"),
        ("C1", "LOAN", 0.3, "R99"),
        ("C1", "LOAN", 0.3, "R98"),
    ]
    return spark.createDataFrame(rows, ["cust_id", "product_family", "propensity", "reason"])


def test_pick_primary_reason(exploded):
    out = {r["product_family"]: r["reason_cd"] for r in nbs.pick_primary_reason(exploded).take(10)}
    # R01 beats R07 by priority; unknown codes tie at DEFAULT_REASON_RANK and sort by code
    assert out == {"CARD": "R01", "LOAN": "R98"}


def test_pick_primary_reason_columns(exploded):
    cols = nbs.pick_primary_reason(exploded).columns
    assert "reason_cd" in cols
    assert "rn" not in cols and "reason_rank" not in cols


def test_rerank_caps_at_max(spark):
    rows = [("C1", f, p) for f, p in [("DDA", 0.1), ("SAV", 0.4), ("CD", 0.4), ("CARD", 0.9), ("LOAN", 0.05)]]
    df = spark.createDataFrame(rows, ["cust_id", "product_family", "propensity"])
    out = nbs.rerank(df).orderBy("rec_rank").take(10)
    assert [r["product_family"] for r in out] == ["CARD", "CD", "SAV"]
    assert [r["rec_rank"] for r in out] == [1, 2, 3]


def test_reason_priority_values_unique():
    assert len(set(nbs.REASON_PRIORITY.values())) == len(nbs.REASON_PRIORITY)
    assert nbs.DEFAULT_REASON_RANK > max(nbs.REASON_PRIORITY.values())


def test_limits():
    assert nbs.MAX_RECS == 3
    assert 0 < nbs.MIN_PROPENSITY < 0.5


def test_reason_mix_prints(exploded, capsys):
    nbs.reason_mix(nbs.pick_primary_reason(exploded))
    out = capsys.readouterr().out
    assert "R01" in out


def test_rerank_ties_break_on_family(spark):
    rows = [("C1", "SAV", 0.4), ("C1", "CD", 0.4), ("C1", "DDA", 0.4), ("C1", "MORT", 0.4)]
    df = spark.createDataFrame(rows, ["cust_id", "product_family", "propensity"])
    fams = [r["product_family"] for r in nbs.rerank(df).orderBy("rec_rank").take(10)]
    assert fams == ["CD", "DDA", "MORT"]


def test_rerank_per_customer(spark):
    rows = [("C1", "SAV", 0.4), ("C2", "CD", 0.3)]
    df = spark.createDataFrame(rows, ["cust_id", "product_family", "propensity"])
    assert {r["rec_rank"] for r in nbs.rerank(df).take(5)} == {1}
