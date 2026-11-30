import pytest

pytest.importorskip("pyspark")

from synthmart.ml_model.features.feature_sets import attrition_feature_set


def test_every_listed_method_exists():
    for m in attrition_feature_set.methods:
        assert callable(getattr(attrition_feature_set, m)), m


def test_thirteen_feature_families():
    # the per-stage loop in build_model_input expects 12-13 frames
    assert len(attrition_feature_set.methods) == 13
    assert len(set(attrition_feature_set.methods)) == 13


def test_path_built_from_run_date(fake_spark):
    fs = attrition_feature_set(fake_spark)
    assert fs.data_mart_name == "SYNTH_MART"
    assert fs._path("CREDIT", "2025-07-27") == "/tables/SYNTH_MART/CREDIT/FD_CREDIT_2025-07-27/202507.parquet"


def test_custom_mart_name(fake_spark):
    fs = attrition_feature_set(fake_spark, data_mart_name="SYNTH_SANDBOX")
    assert fs._path("TXN", "2025-06-29").startswith("/tables/SYNTH_SANDBOX/TXN/")


def test_channel_consumer_sql_period(fake_spark):
    fs = attrition_feature_set(fake_spark)
    fs.channel_consumer("2025-07-27")
    assert "period = '202507'" in fake_spark.statements[-1]


def test_parquet_keeps_known_columns(spark, tmp_path, monkeypatch):
    # write a tiny CREDIT parquet and point _path at it
    df = spark.createDataFrame([("C1", 700, 0.3, 99)], "cust_id string, bureau_score int, utilization_pct double, junk int")
    out = str(tmp_path / "credit.parquet")
    df.write.parquet(out)
    fs = attrition_feature_set(spark)
    monkeypatch.setattr(fs, "_path", lambda area, dt: out)
    got = fs.credit("2025-07-27")
    assert got.columns == ["cust_id", "bureau_score", "utilization_pct"]


def test_describe_runs(fake_spark, capsys):
    fs = attrition_feature_set(fake_spark)
    sources = fs.describe()
    assert set(sources) == set(attrition_feature_set.methods)
    out = capsys.readouterr().out
    assert "parquet CREDIT" in out
    assert "?" not in out


def test_balance_range_sql_lists_three_periods(fake_spark):
    fs = attrition_feature_set(fake_spark)
    fs.balance_range("2025-07-27")
    q = fake_spark.statements[-1]
    assert "'202507'" in q and "'202505'" in q
    assert "core_monthly_balances" in q
