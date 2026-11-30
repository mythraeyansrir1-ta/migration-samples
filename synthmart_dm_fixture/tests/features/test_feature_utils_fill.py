from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, DecimalType

from synthmart.features import feature_utils as fu

SCHEMA = StructType([
    StructField("cust_id", StringType()),
    StructField("period", StringType()),
    StructField("segment_cd", StringType()),
    StructField("txn_cnt", IntegerType()),
    StructField("avg_bal", DecimalType(18, 2)),
    StructField("util", DoubleType()),
])


@pytest.fixture
def gappy(spark):
    rows = [
        ("C1", None, None, None, None, 0.5),
        (None, "202507", "COMM", 3, Decimal("10.50"), None),
    ]
    return spark.createDataFrame(rows, SCHEMA)


def test_fill_nulls_by_type(gappy):
    out = fu.fill_nulls(gappy)
    r = out.where("cust_id = 'C1'").first()
    assert r["segment_cd"] == "UNK"
    assert r["txn_cnt"] == 0
    assert r["avg_bal"] == Decimal("0.00")
    # keys are skipped
    assert r["period"] is None


def test_fill_nulls_custom_values(gappy):
    out = fu.fill_nulls(gappy, num_fill=-1, str_fill="NA", skip=())
    r = out.where("txn_cnt = 3").first()
    assert r["cust_id"] == "NA"
    assert r["util"] == -1.0


def test_ensure_columns(gappy):
    out = fu.ensure_columns(gappy, ["cust_id", "new_col"], default=0)
    assert out.columns[-1] == "new_col"
    assert out.first()["new_col"] == 0


def test_rename_cols_ignores_missing(gappy):
    out = fu.rename_cols(gappy, {"util": "utilization_pct", "nope": "x"})
    assert "utilization_pct" in out.columns
    assert "x" not in out.columns


def test_to_int_counts(spark):
    df = spark.createDataFrame([("C1", None), ("C2", 7.9)], "cust_id string, cnt double")
    out = fu.to_int_counts(df, ["cnt"])
    assert dict(out.dtypes)["cnt"] == "int"
    assert sorted(r["cnt"] for r in out.take(5)) == [0, 7]


def test_checking_dataframe_values(gappy, capsys):
    fu.checking_dataframe_values(gappy, "ftr_test")
    assert "ftr_test ok" in capsys.readouterr().out
    with pytest.raises(AssertionError):
        fu.checking_dataframe_values(gappy.limit(0), "ftr_empty")
