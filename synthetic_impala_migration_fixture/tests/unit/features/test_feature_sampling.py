import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.features import feature_sampling as fs  # noqa: E402


def test_compute_fractions():
    fr = fs.compute_fractions({"LOW": 100, "HIGH": 1000, "MID": 0}, target=200)
    assert fr == {"LOW": 1.0, "HIGH": 0.2, "MID": 1.0}


def test_contract():
    assert fs.INPUTS == [tn.FEAT_STORE_WIDE]
    assert fs.OUTPUTS[0].startswith("/user/analytics/")


def test_stratum_column(spark):
    df = spark.createDataFrame([(1, None), (2, 500), (3, 650), (4, 800)], "customer_sk BIGINT, bureau_score INT")
    strata = {r.customer_sk: r.stratum for r in fs.stratum_column(df).collect()}
    assert strata == {1: "NO_BUREAU", 2: "LOW", 3: "MID", 4: "HIGH"}
    assert fs.stratified_sample(fs.stratum_column(df), {"LOW": 1.0, "MID": 1.0, "HIGH": 1.0, "NO_BUREAU": 1.0}).count() == 4
