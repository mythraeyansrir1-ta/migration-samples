import csv

import pytest

pytest.importorskip("pyspark")

from synthmart.eda import null_report as nr


@pytest.fixture
def recs(spark):
    rows = [("C1", 1, "DDA", 0.4), ("C2", 2, None, float("nan")), ("C3", None, None, 0.1), ("C4", 1, "CD", None)]
    return spark.createDataFrame(rows, "cust_id string, rec_rank int, product_family string, propensity double")


def test_null_counts_counts_nan_for_numeric(recs):
    c = nr.null_counts(recs)
    assert c == {"cust_id": 0, "rec_rank": 1, "product_family": 2, "propensity": 2}


def test_null_rates(recs):
    r = nr.null_rates(recs)
    assert r["product_family"] == 0.5
    assert r["rec_rank"] == 0.25


def test_null_rates_empty(recs):
    assert nr.null_rates(recs.limit(0)) == {}


def test_worst_columns():
    rates = {"a": 0.1, "b": 0.5, "c": 0.0, "d": 0.3}
    assert nr.worst_columns(rates, n=2) == [("b", 0.5), ("d", 0.3)]


def test_save_report(tmp_path):
    p = nr.save_report({"b": 0.5, "a": 0.0}, str(tmp_path / "nulls.csv"))
    rows = list(csv.reader(open(p)))
    assert rows == [["column", "null_rate"], ["a", "0.0"], ["b", "0.5"]]


def test_report_uses_partition_filter(recs, fake_spark_cls, capsys):
    class _S(fake_spark_cls):
        def sql(self, stmt):
            self.statements.append(stmt)
            return recs

    s = _S()
    rates = nr.report(s, nr.DEFAULT_TABLE, "run_date", "2025-07-27")
    assert "run_date = '2025-07-27'" in s.statements[0]
    assert rates["propensity"] == 0.5
    assert "WARN" in capsys.readouterr().out


def test_worst_columns_default_n():
    rates = {"c%d" % i: i / 10.0 for i in range(8)}
    worst = nr.worst_columns(rates)
    assert len(worst) == 5
    assert worst[0] == ("c7", 0.7)


def test_null_counts_string_nan_not_checked(spark):
    # isnan is only applied to numeric columns; the string "NaN" is a value, not a null
    df = spark.createDataFrame([("NaN",), (None,)], "s string")
    assert nr.null_counts(df) == {"s": 1}


def test_default_table_is_mart():
    assert nr.DEFAULT_TABLE.split(".")[0] == "SYNTH_MART"
    assert 0 < nr.WARN_RATE < 0.5
