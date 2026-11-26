import os

from synthmart.common import rdd_helpers as rh


def test_parse_delimited_pads_and_rejects():
    assert rh.parse_delimited("a|b|c\n", "|", 3) == ("a", "b", "c")
    assert rh.parse_delimited("a|b", "|", 3) == ("a", "b", None)
    assert rh.parse_delimited("a|b|c|d", "|", 3) is None
    assert rh.parse_delimited("a,b\r\n", ",", 2) == ("a", "b")


def test_is_header():
    assert rh.is_header("account_id,customer_id", "account_id")
    assert not rh.is_header("A1001,C0001", "account_id")


def test_parse_text_rdd_over_fixture(spark, fixtures_dir):
    path = os.path.join(fixtures_dir, "common", "transactions_sample.psv")
    good, bad = rh.split_good_bad(rh.parse_text_rdd(spark.sparkContext, path, "|", 9))
    assert good.count() == 5
    assert bad.count() == 1  # the row with an extra trailing field


def test_header_is_skipped(spark, fixtures_dir):
    path = os.path.join(fixtures_dir, "common", "accounts_sample.csv")
    rows = rh.parse_text_rdd(spark.sparkContext, path, ",", 10, header_field="account_id").collect()
    assert len(rows) == 4 and rows[0][0] == "A1001"


def test_surrogate_keys_and_sum_by_key(spark):
    sc = spark.sparkContext
    keyed = rh.with_surrogate_keys(sc.parallelize([("x",), ("y",)], 1), offset=100).collect()
    assert keyed == [(101, "x"), (102, "y")]
    totals = dict(rh.sum_by_key(sc.parallelize([("A", 1.5), ("B", 2.0), ("A", 3.0)])).collect())
    assert totals == {"A": 4.5, "B": 2.0}
