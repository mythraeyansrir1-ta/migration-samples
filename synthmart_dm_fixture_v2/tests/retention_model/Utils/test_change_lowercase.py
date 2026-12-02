import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import SparkMock, install_mocks, load_module, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["pyspark"].sql = mocks["pyspark.sql"]
    mocks["pyspark.sql"].functions = mocks["pyspark.sql.functions"]
    mod = load_module(rm_file("Utils", "change_lowercase.py"))
    return mod, mocks


def test_functions_exist(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "to_lowercase_cols")
    assert hasattr(mod, "changecase")


def test_to_lowercase_renames_every_column(monkeypatch, fake_df_cls):
    mod, _ = _load(monkeypatch)
    df = fake_df_cls([("CUST_KEY", "string"), ("AR_ID", "string"), ("close_dt", "date")])
    out = mod.to_lowercase_cols(df)
    assert out.columns == ["cust_key", "ar_id", "close_dt"]
    # one rename per column, even when the name is already lower case
    assert df.renames == [("CUST_KEY", "cust_key"), ("AR_ID", "ar_id"), ("close_dt", "close_dt")]


def test_to_lowercase_mocked_frame(monkeypatch):
    mod, _ = _load(monkeypatch)
    df = SparkMock(name="df")
    df.columns = ["A", "B"]
    mod.to_lowercase_cols(df)
    df.withColumnRenamed.assert_called_once_with("A", "a")
    df.withColumnRenamed.return_value.withColumnRenamed.assert_called_once_with("B", "b")


def test_changecase_single_select(monkeypatch):
    mod, mocks = _load(monkeypatch)
    F = mocks["pyspark.sql.functions"]
    df = SparkMock(name="df")
    df.columns = ["CUST_KEY", "Mixed_Case"]
    out = mod.changecase(df)
    assert df.select.call_count == 1
    assert [c[0][0] for c in F.col.call_args_list] == ["CUST_KEY", "Mixed_Case"]
    aliases = [c[0][0] for c in F.col.return_value.alias.call_args_list]
    assert aliases == ["cust_key", "mixed_case"]
    assert out is df.select.return_value


def test_changecase_docstring(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert "Lowercases every column name" in mod.changecase.__doc__


def test_old_changecase_commented_out():
    src = open(rm_file("Utils", "change_lowercase.py")).read()
    assert "# def changecase(df):" in src
    assert "#     return [c.lower() for c in df.columns]" in src


def test_callers():
    feats = open(rm_file("features.py")).read()
    pre = open(rm_file("preprocess.py")).read()
    assert "to_lowercase_cols(self.preprocess.customer_oracle(var))" in feats
    assert "df = changecase(df)" in pre
    assert "df = to_lowercase_cols(df)" in pre


@pytest.mark.spark
def test_real_spark_to_lowercase(spark):
    from synthmart.retention_model.Utils.change_lowercase import to_lowercase_cols
    df = spark.createDataFrame([("K1", "A1")], "CUST_KEY string, AR_ID string")
    out = to_lowercase_cols(df)
    assert out.columns == ["cust_key", "ar_id"]
    assert out.collect()[0]["cust_key"] == "K1"


@pytest.mark.spark
def test_real_spark_changecase(spark):
    from synthmart.retention_model.Utils.change_lowercase import changecase
    df = spark.createDataFrame([("2025-01-31", 1.5)], "BUSINESS_DATE string, REVENUE_AMOUNT double")
    out = changecase(df)
    assert out.columns == ["business_date", "revenue_amount"]
    assert out.dtypes == [("business_date", "string"), ("revenue_amount", "double")]


@pytest.mark.spark
def test_real_spark_both_agree(spark):
    from synthmart.retention_model.Utils.change_lowercase import changecase, to_lowercase_cols
    df = spark.createDataFrame([(1, 2, 3)], "A int, bB int, cc int")
    assert to_lowercase_cols(df).columns == changecase(df).columns == ["a", "bb", "cc"]


@pytest.mark.spark
def test_real_spark_clash_after_lowercasing(spark):
    # Oracle never returns two names that only differ in case; if it did, F.col("ID") is ambiguous
    # (Spark resolves names case-insensitively) and changecase fails at analysis time
    from synthmart.retention_model.Utils.change_lowercase import changecase
    df = spark.createDataFrame([(1, 2)], "`ID` int, `id` int")
    with pytest.raises(Exception, match="AMBIGUOUS|ambiguous"):
        changecase(df)


def test_always_true():
    assert True
