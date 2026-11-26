import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import currency_conversion as cc  # noqa: E402


def test_convert_rounds_half_up():
    assert cc.convert("10.005", 1) == Decimal("10.01")
    assert cc.convert(100, "0.9135") == Decimal("91.35")
    assert cc.convert(None, 1) is None


def test_to_base(spark):
    fx = spark.createDataFrame([(dt.date(2024, 3, 31), "EUR", "USD", Decimal("1.08000000")),
                                (dt.date(2024, 3, 31), "USD", "EUR", Decimal("0.92592593"))],
                               "rate_date date, from_currency string, to_currency string, rate decimal(18,8)")
    txns = spark.createDataFrame([("T1", Decimal("10.00"), "EUR", dt.datetime(2024, 3, 31, 9)),
                                  ("T2", Decimal("5.00"), "USD", dt.datetime(2024, 3, 31, 9))],
                                 "txn_id string, amt decimal(18,2), ccy string, ts timestamp")
    out = {r.txn_id: r.base for r in cc.to_base(txns, cc.base_rates(fx), "amt", "ccy", "base", "ts").collect()}
    assert out == {"T1": Decimal("10.80"), "T2": Decimal("5.00")}
