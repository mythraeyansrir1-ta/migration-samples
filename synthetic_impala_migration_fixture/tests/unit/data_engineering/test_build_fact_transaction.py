import datetime as dt
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.data_engineering import build_fact_transaction as job  # noqa: E402


def test_inputs_are_catalog_tables():
    assert all(t in tn.ALL_TABLES for t in job.INPUTS)
    assert job.OUTPUTS == [tn.CORE_FACT_TRANSACTION]


def test_is_reversal():
    assert job.is_reversal("reversal")
    assert not job.is_reversal(None)


def test_transform(spark):
    ts = dt.datetime(2024, 3, 31, 12, 0)
    txns = spark.createDataFrame(
        [("T1", "A1", "M1", ts, Decimal("20.00"), "EUR", "POS", "PURCHASE", "POSTED", ts, "2024-03-31", "b01"),
         ("T1", "A1", "M1", ts, Decimal("20.00"), "EUR", "POS", "PURCHASE", "POSTED",
          ts - dt.timedelta(hours=1), "2024-03-31", "b00"),
         ("T2", "A1", "M9", ts, Decimal("3.00"), "USD", "WEB", "REVERSAL", "POSTED", ts, "2024-03-31", "b01")],
        "txn_id string, account_id string, merchant_id string, txn_ts timestamp, amount decimal(18,2), "
        "currency_code string, channel string, txn_type string, status string, ingest_ts timestamp, "
        "txn_date string, batch_id string")
    accounts = spark.createDataFrame([("A1", 11, "C1", True)],
                                     "account_id string, account_sk bigint, customer_id string, is_current boolean")
    customers = spark.createDataFrame([("C1", 21, True)], "customer_id string, customer_sk bigint, is_current boolean")
    merchants = spark.createDataFrame([("M1", 31)], "merchant_id string, merchant_sk bigint")
    fx = spark.createDataFrame([(dt.date(2024, 3, 31), "EUR", "USD", Decimal("1.10"))],
                               "rate_date date, from_currency string, to_currency string, rate decimal(18,8)")
    out = job.transform(txns, accounts, customers, merchants, fx)
    assert missing_columns(out, tn.CORE_FACT_TRANSACTION) == []
    rows = {r.txn_id: r for r in out.collect()}
    assert len(rows) == 2
    assert rows["T1"].amount_base == Decimal("22.00")
    assert rows["T1"].load_batch_id == "b01"
    assert rows["T1"].customer_sk == 21
    assert rows["T2"].is_reversal is True
    assert rows["T2"].merchant_sk is None
