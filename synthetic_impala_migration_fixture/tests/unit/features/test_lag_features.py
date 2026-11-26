import pytest

pytest.importorskip("pyspark")

from synthmart.features import lag_features as lf  # noqa: E402


def test_names():
    assert lf.lag_column_name("balance", 7) == "balance_lag7"
    assert lf.delta_column_name("balance", 1) == "balance_delta1"


def test_add_lag_features(spark):
    df = spark.createDataFrame([(1, "2024-03-01", 10.0), (1, "2024-03-02", 15.0), (1, "2024-03-03", 12.0)],
                               "customer_sk BIGINT, d STRING, balance DOUBLE")
    rows = lf.add_lag_features(df, "customer_sk", "d", ["balance"], lags=(1,)).orderBy("d").collect()
    assert rows[0].balance_lag1 is None
    assert rows[1].balance_delta1 == 5.0
    lead = lf.add_lead_label(df, "customer_sk", "d", "balance", 2).orderBy("d").first()
    assert lead.balance_lead2 == 12.0
