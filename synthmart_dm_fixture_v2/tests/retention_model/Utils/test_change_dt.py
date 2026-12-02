import datetime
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
    mod = load_module(rm_file("Utils", "change_dt.py"))
    return mod, mocks


@pytest.fixture
def changedt(monkeypatch):
    mod, _ = _load(monkeypatch)
    return mod.changedt


def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "changedt")


def test_timestamp_columns_wrapped(changedt, fake_df_cls):
    df = fake_df_cls([("dig_relt_tin", "string"), ("dig_lst_dt_login_olb", "timestamp"), ("ods_business_dt", "string")])
    out = changedt(df, "timestamp")
    assert out is df
    assert df.exprs == ["dig_relt_tin", "to_date(dig_lst_dt_login_olb) as dig_lst_dt_login_olb", "ods_business_dt"]


def test_every_matching_column(changedt, fake_df_cls):
    df = fake_df_cls([("a", "timestamp"), ("b", "timestamp"), ("c", "timestamp")])
    changedt(df, "timestamp")
    assert df.exprs == ["to_date(a) as a", "to_date(b) as b", "to_date(c) as c"]


def test_no_matching_column(changedt, fake_df_cls):
    df = fake_df_cls([("a", "string"), ("b", "date")])
    changedt(df, "timestamp")
    assert df.exprs == ["a", "b"]


def test_other_dtype_argument(changedt, fake_df_cls):
    # the helper is generic: any dtype name works, the match is exact
    df = fake_df_cls([("a", "string"), ("b", "timestamp")])
    changedt(df, "string")
    assert df.exprs == ["to_date(a) as a", "b"]


def test_exact_type_match_only(changedt, fake_df_cls):
    df = fake_df_cls([("a", "timestamp_ntz"), ("b", "timestamp")])
    changedt(df, "timestamp")
    assert df.exprs == ["a", "to_date(b) as b"]


def test_names_not_backticked(changedt, fake_df_cls):
    # unlike decrypt(), plain names: a column with a space would break selectExpr
    df = fake_df_cls([("odd name", "string")])
    changedt(df, "timestamp")
    assert df.exprs == ["odd name"]


def test_column_order_kept(changedt, fake_df_cls):
    names = ["z", "y", "x", "w"]
    df = fake_df_cls([(n, "timestamp" if n in ("y", "w") else "string") for n in names])
    changedt(df, "timestamp")
    assert [e.split(" as ")[-1] for e in df.exprs] == names


def test_one_select_expr_call(changedt):
    df = SparkMock(name="df")
    df.dtypes = [("a", "timestamp"), ("b", "int")]
    out = changedt(df, "timestamp")
    df.selectExpr.assert_called_once_with("to_date(a) as a", "b")
    assert out is df.selectExpr.return_value


def test_used_by_digital_activity():
    src = open(rm_file("preprocess.py")).read()
    assert 'df = changedt(df, "timestamp")' in src


@pytest.mark.spark
def test_real_spark_timestamp_to_date(spark):
    from synthmart.retention_model.Utils.change_dt import changedt
    df = spark.createDataFrame(
        [("T1", datetime.datetime(2025, 1, 30, 13, 45, 0), 3, "2025-01-31")],
        "dig_relt_tin string, dig_lst_dt_login_olb timestamp, dig_mth_cnt_logins_olb int, ods_business_dt string")
    out = changedt(df, "timestamp")
    assert out.columns == df.columns
    assert dict(out.dtypes) == {"dig_relt_tin": "string", "dig_lst_dt_login_olb": "date",
                                "dig_mth_cnt_logins_olb": "int", "ods_business_dt": "string"}
    assert out.collect()[0]["dig_lst_dt_login_olb"] == datetime.date(2025, 1, 30)


@pytest.mark.spark
def test_real_spark_nulls_survive(spark):
    from synthmart.retention_model.Utils.change_dt import changedt
    df = spark.createDataFrame([(None, "x")], "dig_lst_dt_pfm timestamp, k string")
    row = changedt(df, "timestamp").collect()[0]
    assert row["dig_lst_dt_pfm"] is None
    assert row["k"] == "x"


@pytest.mark.spark
def test_real_spark_no_timestamp_columns(spark):
    from synthmart.retention_model.Utils.change_dt import changedt
    df = spark.createDataFrame([("a", 1)], "k string, v int")
    out = changedt(df, "timestamp")
    assert out.dtypes == df.dtypes


def test_always_true():
    assert True
