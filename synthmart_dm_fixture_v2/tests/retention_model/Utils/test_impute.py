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
    mocks["pyspark.sql"].functions = mocks["pyspark.sql.functions"]
    mod = load_module(rm_file("Utils", "Impute.py"))
    return mod, mocks


def test_function_exists(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "impute")


def test_docstring_does_not_match_code(monkeypatch):
    # the docstring promises -999 for decimals / doubles, the code fills 0
    mod, _ = _load(monkeypatch)
    assert "-999" in mod.impute.__doc__
    src = open(rm_file("Utils", "Impute.py")).read()
    live = [l for l in src.splitlines() if not l.lstrip().startswith("#")]
    assert any("df_num = df.select(num_cols).na.fill(0)" in l for l in live)
    assert not any("-999" in l for l in live if "def " not in l and '"""' not in l and "Imputes" not in l)


def test_mocked_three_selects_and_outer_joins(monkeypatch):
    mod, mocks = _load(monkeypatch)
    df = SparkMock(name="df")
    df.dtypes = [("cust_key", "string"), ("rev_1", "decimal(18,2)"), ("callcount", "bigint"),
                 ("DD_dpm_balcur", "double"), ("last_dt", "date"), ("flag", "boolean"), ("score", "float")]
    mod.impute(df)
    selects = [c[0][0] for c in df.select.call_args_list]
    assert selects == [["cust_key"], ["rev_1", "DD_dpm_balcur"], ["callcount"]]
    fills = [c[0][0] for c in df.select.return_value.na.fill.call_args_list]
    assert fills == ["unknown", 0, 0]
    mocks["pyspark.sql.functions"].monotonically_increasing_id.assert_called()
    assert mocks["pyspark.sql.functions"].monotonically_increasing_id.call_count == 3


def test_mocked_join_on_id(monkeypatch):
    mod, _ = _load(monkeypatch)
    df = SparkMock(name="df")
    df.dtypes = [("a", "string")]
    out = mod.impute(df)
    with_id = df.select.return_value.na.fill.return_value.withColumn.return_value
    with_id.join.assert_called_once_with(with_id, "id", "outer")
    with_id.join.return_value.join.assert_called_once_with(with_id, "id", "outer")
    assert out is with_id.join.return_value.join.return_value.drop.return_value


@pytest.mark.parametrize("dtype,bucket", [
    ("string", "str"), ("double", "num"), ("decimal(38,10)", "num"), ("int", "int"), ("bigint", "int"),
    ("smallint", "int"), ("tinyint", "int"), ("float", None), ("date", None), ("timestamp", None),
    ("boolean", None), ("array<double>", None),
])
def test_type_buckets(monkeypatch, dtype, bucket):
    mod, _ = _load(monkeypatch)
    df = SparkMock(name="df")
    df.dtypes = [("c", dtype)]
    mod.impute(df)
    selects = [c[0][0] for c in df.select.call_args_list]
    expected = {"str": [["c"], [], []], "num": [[], ["c"], []], "int": [[], [], ["c"]], None: [[], [], []]}
    assert selects == expected[bucket]


@pytest.mark.spark
def test_real_spark_fills_and_drops(spark):
    from synthmart.retention_model.Utils.Impute import impute
    df = spark.createDataFrame(
        [("K1", None, None, None, datetime.date(2025, 1, 1), True),
         ("K2", 2.5, 7, "x", None, None)],
        "cust_key string, rev_1 double, callcount bigint, callreason string, load_dt date, flag boolean")
    out = impute(df)
    assert sorted(out.columns) == ["callcount", "callreason", "cust_key", "rev_1"]
    rows = {r["cust_key"]: r for r in out.collect()}
    assert rows["K1"]["rev_1"] == 0.0          # not -999
    assert rows["K1"]["callcount"] == 0
    assert rows["K1"]["callreason"] == "unknown"
    assert rows["K2"]["rev_1"] == 2.5 and rows["K2"]["callcount"] == 7


@pytest.mark.spark
def test_real_spark_row_count_kept_on_one_partition(spark):
    from synthmart.retention_model.Utils.Impute import impute
    df = spark.createDataFrame([("K%d" % i, float(i), i) for i in range(20)], "k string, v double, n int").coalesce(1)
    out = impute(df)
    assert out.count() == 20
    assert {r["k"]: r["n"] for r in out.collect()}["K7"] == 7


def test_always_true():
    assert True
