"""Unit tests for engineering.staging.stage_pos_line_items."""
import decimal

import pytest

from store_analytics.common.table_registry import Tables
from store_analytics.engineering.staging.stage_pos_line_items import (
    StagePosLineItemsJob,
    cleanse_line_items,
    is_valid_upc,
    normalize_upc,
    upc_check_digit,
    upc_valid_column,
    validate_line_math,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.spark_helpers import assert_matches_table_schema, stub_job_io, table_df


def test_upc_check_digit_pure_python():
    assert upc_check_digit("07300000070") == 7
    assert is_valid_upc("073000000707")
    assert not is_valid_upc("073000000708")
    assert not is_valid_upc("12345")
    with pytest.raises(ValueError):
        upc_check_digit("123")


@pytest.mark.spark
def test_normalize_upc_variants(spark):
    df = spark.createDataFrame([("073000000707",), ("0073000000707",), ("07300000070",), ("0-73000-00070-7",),
                                ("12345",), (None,)], "upc STRING")
    out = df.select(normalize_upc("upc").alias("n")).collect()
    assert [r["n"] for r in out] == ["073000000707", "073000000707", "073000000707", "073000000707", None, None]
    flags = df.select(upc_valid_column(normalize_upc("upc")).alias("ok")).collect()
    assert [r["ok"] for r in flags] == [True, True, True, True, False, False]


@pytest.mark.spark
def test_cleanse_and_line_math(spark):
    raw = sample_rows.raw_pos_line_items_rows()[0]
    rows = [dict(raw),
            dict(raw, line_nbr="2", ext_price="10.00"),                         # ext price off
            dict(raw, line_nbr="3", line_discount_amt="-1.00"),                 # discount sign
            dict(raw, line_nbr="4", return_flag="", qty="-1", ext_price="-4.99", unit_price="4.99",
                 line_discount_amt="0.00"),
            dict(raw, line_nbr="5", promo_id="COUPON-778812")]
    out = validate_line_math(cleanse_line_items(raw_df(spark, "pos_line_items", rows)))
    result = dict((r["line_nbr"], r) for r in out.collect())
    assert result[1]["line_math_ok"] is True
    assert result[2]["line_math_ok"] is False and result[2]["ext_price_diff"] == decimal.Decimal("0.02")
    assert result[3]["line_math_ok"] is False
    assert result[4]["return_flag"] is True
    assert result[5]["promo_id"] is None and result[5]["promo_dropped"] is True


@pytest.mark.spark
def test_job_stages_lines_with_header_business_date(spark, job_config, run_date):
    headers = table_df(spark, Tables.STG_POS_TRANSACTIONS,
                       [r for r in sample_rows.stg_pos_transactions_rows() if r["ingest_dt"] == "2024-01-15"])
    job = StagePosLineItemsJob(spark, job_config, run_date, params={"write_rejects": "false"})
    captured = stub_job_io(job, {
        Tables.RAW_POS_LINE_ITEMS: raw_df(spark, "pos_line_items"),
        Tables.STG_POS_TRANSACTIONS: headers,
        Tables.STG_POS_LINE_ITEMS: table_df(spark, Tables.STG_POS_LINE_ITEMS),
    })
    result = job.run(raise_on_failure=True)
    out = captured[Tables.STG_POS_LINE_ITEMS]
    assert_matches_table_schema(out, Tables.STG_POS_LINE_ITEMS)
    expected = [r for r in sample_rows.stg_pos_line_items_rows() if r["ingest_dt"] == "2024-01-15"]
    got = dict(((r["txn_id"], r["line_nbr"]), r) for r in out.collect())
    assert len(got) == len(expected)
    for exp in expected:
        row = got[(exp["txn_id"], exp["line_nbr"])]
        assert row["business_dt"] == exp["business_dt"]
        assert row["ext_price"] == exp["ext_price"]
        assert row["return_flag"] == exp["return_flag"]
        assert row["upc"] == exp["upc"]
    assert result.metrics["duplicate_rows"] == 2      # re-sent receipt with two lines
    assert result.metrics["orphan_lines"] == 0
    assert result.metrics["return_lines"] == 3


@pytest.mark.spark
def test_orphans_rejected_when_configured(spark, job_config, run_date):
    config = job_config.with_overrides({"staging.pos_line_items.reject_orphans": True})
    job = StagePosLineItemsJob(spark, config, run_date,
                               params={"write_rejects": "false", "ignore_reject_threshold": "true"})
    captured = stub_job_io(job, {
        Tables.RAW_POS_LINE_ITEMS: raw_df(spark, "pos_line_items"),
        Tables.STG_POS_TRANSACTIONS: table_df(spark, Tables.STG_POS_TRANSACTIONS),
        Tables.STG_POS_LINE_ITEMS: table_df(spark, Tables.STG_POS_LINE_ITEMS),
    })
    result = job.run(raise_on_failure=True)
    assert result.metrics["orphan_lines"] == result.metrics["rejected_rows"]
    assert result.metrics["rejects.ORPHAN_LINE"] > 0
    assert Tables.STG_POS_LINE_ITEMS not in captured
