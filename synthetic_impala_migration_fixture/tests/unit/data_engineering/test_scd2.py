import datetime as dt

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import scd2  # noqa: E402

DIM = "sk bigint, k string, attr string, record_hash string, effective_from date, effective_to date, is_current boolean"


@pytest.mark.parametrize("cur,inc,expected", [(None, "h", "NEW"), ("h", None, "MISSING"),
                                              ("h", "h", "UNCHANGED"), ("h", "x", "CHANGED")])
def test_change_type(cur, inc, expected):
    assert scd2.change_type(cur, inc) == expected


def test_apply_scd2(spark):
    high = dt.date(9999, 12, 31)
    existing = spark.createDataFrame([
        (1, "A", "red", "h_red", dt.date(2024, 1, 1), high, True),
        (2, "B", "blue", "h_blue", dt.date(2024, 1, 1), high, True),
        (3, "C", "old", "h_old", dt.date(2023, 1, 1), dt.date(2023, 12, 31), False),
    ], DIM)
    incoming = spark.createDataFrame([("A", "green", "h_green"), ("D", "new", "h_new")],
                                     "k string, attr string, record_hash string")
    out = {(r.k, r.is_current): r for r in scd2.apply_scd2(existing, incoming, "k", "sk", "2024-03-31").collect()}
    assert out[("A", False)].effective_to == dt.date(2024, 3, 30)
    assert out[("A", True)].attr == "green"
    assert out[("A", True)].effective_from == dt.date(2024, 3, 31)
    assert out[("B", True)].sk == 2
    assert out[("C", False)].attr == "old"
    assert {out[("A", True)].sk, out[("D", True)].sk} == {4, 5}
    assert len(out) == 5
