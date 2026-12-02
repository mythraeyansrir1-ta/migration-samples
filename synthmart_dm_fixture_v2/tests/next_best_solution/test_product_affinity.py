import pytest

pytest.importorskip("pyspark")

from synthmart.next_best_solution import product_affinity as pa


def test_default_prior_families():
    assert set(pa.DEFAULT_PRIOR) == {"DDA", "SAV", "CD", "LOAN", "MORT", "CARD"}
    assert all(0 < v < 1 for v in pa.DEFAULT_PRIOR.values())


def test_thresholds():
    assert pa.MIN_SUPPORT < pa.MIN_CONFIDENCE
    assert pa.MAX_ANTECEDENT_LEN == 1


def test_prior_frame(spark):
    df = pa.prior_frame(spark)
    assert df.count() == 6
    assert df.columns == ["consequent_family", "prior"]


@pytest.fixture
def affinity(spark):
    rows = [("DDA", "SAV", 0.4, 1.2), ("DDA", "CARD", 0.2, 1.1), ("SAV", "CARD", 0.3, 1.5)]
    return spark.createDataFrame(rows, ["antecedent_family", "consequent_family", "confidence", "lift"])


def test_customer_affinity_takes_max(spark, affinity):
    holdings = spark.createDataFrame([("C1", "DDA"), ("C1", "SAV")], ["cust_id", "product_family"])
    out = {r["product_family"]: r["affinity"] for r in pa.customer_affinity(holdings, affinity).take(10)}
    assert out == {"SAV": 0.4, "CARD": 0.3}


def test_missing_consequents(affinity):
    assert pa.missing_consequents(affinity) == ["DDA", "CD", "LOAN", "MORT"]


def test_affinity_matrix(affinity):
    m = pa.affinity_matrix(affinity)
    assert m.columns == ["antecedent_family"] + sorted(pa.DEFAULT_PRIOR)
    dda = m.where("antecedent_family = 'DDA'").first()
    assert dda["SAV"] == 0.4 and dda["MORT"] is None
