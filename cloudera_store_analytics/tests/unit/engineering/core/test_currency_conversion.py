"""Tests for engineering.core.currency_conversion."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import DataQualityError, SchemaMismatchError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import currency_conversion as cc

from sa_testkit.builders import fx_rates_df
from sa_testkit.spark_helpers import create_df, filter_condition, rows_as_dicts

pytestmark = pytest.mark.spark


class TableReader(object):
    """read_table stand-in recording the partition filters it was given."""

    def __init__(self, frames):
        self.frames = frames
        self.calls = []

    def __call__(self, table_name, partition_filter=None):
        self.calls.append((table_name, partition_filter))
        frame = self.frames[table_name]
        condition = filter_condition(partition_filter)
        return frame.where(condition) if condition is not None else frame


def rates_by_day(df, currency="CAD"):
    return dict((r["rate_dt"], r) for r in rows_as_dicts(df) if r["from_currency_cd"] == currency)


def test_load_fx_rates_covers_every_day_with_identity_rows(spark):
    reader = TableReader({Tables.STG_FX_RATES: fx_rates_df(spark)})
    fx = cc.load_fx_rates(reader, "2024-01-13", "2024-01-15", lookback_days=2)
    assert reader.calls == [(Tables.STG_FX_RATES, "rate_dt BETWEEN '2024-01-11' AND '2024-01-15'")]
    assert tuple(fx.columns) == cc.FX_COLUMNS
    cad = rates_by_day(fx)
    assert sorted(cad) == ["2024-01-13", "2024-01-14", "2024-01-15"]
    assert cad["2024-01-13"]["rate"] == Decimal("0.74610162")
    assert cad["2024-01-14"]["is_carried_forward"] is True and cad["2024-01-14"]["carry_days"] == 2
    assert cad["2024-01-15"]["rate"] == Decimal("0.74560095") and not cad["2024-01-15"]["is_carried_forward"]
    usd = rates_by_day(fx, "USD")
    assert all(row["rate"] == Decimal("1") for row in usd.values()) and len(usd) == 3


def test_missing_days_are_carried_forward_up_to_the_limit(spark):
    rows = [r for r in rows_as_dicts(fx_rates_df(spark)) if r["rate_dt"] in ("2024-01-11",)]
    reader = TableReader({Tables.STG_FX_RATES: create_df(spark, rows, Tables.STG_FX_RATES)})
    fx = cc.load_fx_rates(reader, "2024-01-12", "2024-01-15", lookback_days=1, max_carry_days=2)
    cad = rates_by_day(fx)
    assert cad["2024-01-12"]["rate"] == Decimal("0.74443535")
    assert cad["2024-01-13"]["carry_days"] == 2 and cad["2024-01-13"]["rate"] is not None
    assert cad["2024-01-14"]["rate"] is None, "beyond max_carry_days the rate must stay NULL"


def test_inverse_quotes_fill_gaps(spark):
    rows = [{"from_currency_cd": "USD", "to_currency_cd": "CAD", "rate": "1.25000000", "rate_type": "DAILY_CLOSE",
             "rate_dt": "2024-01-15", "is_carried_forward": False}]
    reader = TableReader({Tables.STG_FX_RATES: create_df(spark, rows, Tables.STG_FX_RATES)})
    fx = cc.load_fx_rates(reader, "2024-01-15", "2024-01-15", lookback_days=0)
    assert rates_by_day(fx)["2024-01-15"]["rate"] == Decimal("0.80000000")


def test_other_rate_types_are_ignored(spark):
    rows = rows_as_dicts(fx_rates_df(spark))
    for row in rows:
        row["rate_type"] = "MONTH_AVG"
    reader = TableReader({Tables.STG_FX_RATES: create_df(spark, rows, Tables.STG_FX_RATES)})
    fx = cc.load_fx_rates(reader, "2024-01-15", "2024-01-15", lookback_days=0)
    assert rates_by_day(fx) == {}


def test_load_fx_rates_validates_input(spark):
    wrong = create_df(spark, [{"x": 1}], "x INT")

    def reader(table_name, partition_filter=None):
        return wrong

    with pytest.raises(SchemaMismatchError):
        cc.load_fx_rates(reader, "2024-01-15", "2024-01-15")
    with pytest.raises(ValueError):
        cc.load_fx_rates(reader, "2024-01-16", "2024-01-15")


@pytest.fixture
def fx(spark):
    reader = TableReader({Tables.STG_FX_RATES: fx_rates_df(spark)})
    return cc.load_fx_rates(reader, "2024-01-11", "2024-01-15")


@pytest.fixture
def sales(spark):
    return create_df(spark, [
        {"id": 1, "currency_cd": "CAD", "sale_dt": "2024-01-15", "net_amt": "100.00", "tax_amt": "13.00"},
        {"id": 2, "currency_cd": "USD", "sale_dt": "2024-01-15", "net_amt": "19.99", "tax_amt": "1.30"},
        {"id": 3, "currency_cd": None, "sale_dt": "2024-01-14", "net_amt": "5.00", "tax_amt": None},
        {"id": 4, "currency_cd": "cad", "sale_dt": "2024-01-13", "net_amt": "10.00", "tax_amt": "1.30"},
        {"id": 5, "currency_cd": "CAD", "sale_dt": "2024-01-20", "net_amt": "10.00", "tax_amt": "1.30"},
    ], "id INT, currency_cd STRING, sale_dt STRING, net_amt DECIMAL(18,2), tax_amt DECIMAL(18,2)")


def test_convert_to_base(spark, fx, sales):
    converted = cc.convert_to_base(sales, ["net_amt", "tax_amt"], "currency_cd", "sale_dt", fx)
    rows = dict((r["id"], r) for r in rows_as_dicts(converted))
    assert rows[1]["fx_rate_to_usd"] == Decimal("0.74560095")
    assert rows[1]["net_amt_usd"] == Decimal("74.56") and rows[1]["tax_amt_usd"] == Decimal("9.69")
    assert rows[2]["net_amt_usd"] == Decimal("19.99") and rows[2]["fx_rate_to_usd"] == Decimal("1")
    assert rows[3]["net_amt_usd"] == Decimal("5.00") and rows[3]["tax_amt_usd"] is None
    assert rows[4]["net_amt_usd"] == Decimal("7.46")
    assert rows[5]["fx_rate_to_usd"] is None and rows[5]["net_amt_usd"] is None
    assert not [c for c in converted.columns if c.startswith("_fx")]
    summary = cc.missing_rate_summary(converted, date_col="sale_dt")
    assert summary == {"rows_without_rate": 1, "pairs": ["CAD/2024-01-20"]}


def test_convert_to_base_with_date_column_and_mapping(spark, fx):
    frame = create_df(spark, [{"currency_cd": "CAD", "d": datetime.date(2024, 1, 12), "refund": "50.00"}],
                      "currency_cd STRING, d DATE, refund DECIMAL(18,2)")
    converted = cc.convert_to_base(frame, {"refund": "refund_amt_usd"}, "currency_cd", "d", fx, rate_out_col="r")
    row = rows_as_dicts(converted)[0]
    assert row["refund_amt_usd"] == Decimal("37.31") and row["r"] == Decimal("0.74610162")


def test_missing_rate_policies(spark, fx, sales):
    with pytest.raises(DataQualityError) as err:
        cc.convert_to_base(sales, "net_amt", "currency_cd", "sale_dt", fx, on_missing="error")
    assert "CAD/2024-01-20" in str(err.value)
    latest = cc.convert_to_base(sales, "net_amt", "currency_cd", "sale_dt", fx, on_missing="latest")
    row = [r for r in rows_as_dicts(latest) if r["id"] == 5][0]
    assert row["fx_rate_to_usd"] == Decimal("0.74560095")
    with pytest.raises(ValueError):
        cc.convert_to_base(sales, "net_amt", "currency_cd", "sale_dt", fx, on_missing="zero")
    with pytest.raises(SchemaMismatchError):
        cc.convert_to_base(sales, "gross_amt", "currency_cd", "sale_dt", fx)


def test_rate_lookup_and_default_window(spark, fx):
    lookup = cc.rate_lookup(fx)
    assert lookup[("2024-01-15", "CAD")] == Decimal("0.74560095")
    assert lookup[("2024-01-15", "USD")] == Decimal("1")
    assert cc.default_fx_window("2024-01-15", 7) == (datetime.date(2024, 1, 8), datetime.date(2024, 1, 15))
