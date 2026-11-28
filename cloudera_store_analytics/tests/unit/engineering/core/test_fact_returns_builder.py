"""Unit tests for engineering.core.fact_returns_builder."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, create_df, rows_as_dicts, stub_job_io, table_df

F = pytest.importorskip("pyspark.sql.functions")
frb = pytest.importorskip("store_analytics.engineering.core.fact_returns_builder")

pytestmark = pytest.mark.spark

D = Decimal
dt = datetime.datetime


def _frames(spark, returns_rows=None, history_rows=None):
    frames = builders.frames_for(spark, (Tables.STG_RETURNS, Tables.FACT_SALES_TXN, Tables.FACT_SALES_LINE,
                                         Tables.DIM_STORE, Tables.DIM_PRODUCT, Tables.DIM_CUSTOMER,
                                         Tables.STG_FX_RATES), stg_returns=returns_rows)
    frames[Tables.FACT_RETURNS] = table_df(spark, Tables.FACT_RETURNS, history_rows or [])
    return frames


def test_classify_return_reasons(spark):
    rows = [{"return_reason_cd": code} for code in ("DAMAGED", " wrong_size ", "NO_RECEIPT", "BROKEN", None)]
    result = rows_as_dicts(frb.classify_return_reasons(create_df(spark, rows, "return_reason_cd STRING")))
    assert [(r["return_reason_cd"], r["return_reason_group"]) for r in result] == [
        ("DAMAGED", "QUALITY"), ("WRONG_SIZE", "FIT"), ("NO_RECEIPT", "POLICY"), ("OTHER", "OTHER"),
        ("OTHER", "OTHER")]
    assert result[3]["raw_reason_cd"] == "BROKEN"


def test_prepare_returns_dedupes_and_normalises(spark):
    base = sample_rows.stg_returns_rows()[1]
    later = dict(base, refund_amt=D("-45.00"), return_qty=-1, channel=None,
                 load_ts=base["load_ts"] + datetime.timedelta(hours=3))
    prepared = rows_as_dicts(frb.prepare_returns(builders.stg_returns_df(spark, [base, later])))
    assert len(prepared) == 1
    assert (prepared[0]["refund_amt"], prepared[0]["return_qty"], prepared[0]["channel"]) == (D("45.00"), 1, "STORE")
    assert prepared[0]["original_txn_id"] is None and prepared[0]["original_order_id"] == "W5100039871"


def test_match_returns_to_sales(spark):
    returns = frb.prepare_returns(builders.stg_returns_df(spark))
    matched = frb.match_returns_to_sales(returns, builders.fact_sales_txn_df(spark), builders.fact_sales_line_df(spark))
    assert_rows_equal(matched, [
        {"return_id": "RTN000900101", "original_txn_id": "TS01012024011400001", "original_sale_dt": "2024-01-14",
         "loyalty_id": "L000100608", "days_since_purchase": 1, "purchased_qty": 1, "paid_unit_net": D("69.99"),
         "is_matched": True, "original_store_id": "S0101"},
        {"return_id": "RTN000900102", "original_txn_id": "W5100039871", "original_sale_dt": None,
         "loyalty_id": None, "days_since_purchase": None, "purchased_qty": None, "paid_unit_net": None,
         "is_matched": False, "original_store_id": None},
        {"return_id": "RTN000900103", "original_txn_id": "TS01092024011400004", "original_sale_dt": "2024-01-14",
         "loyalty_id": "L000100336", "days_since_purchase": 1, "purchased_qty": 2, "paid_unit_net": D("22.49"),
         "is_matched": True, "original_store_id": "S0109"},
        {"return_id": "RTN000900104", "original_txn_id": None, "original_sale_dt": None, "loyalty_id": None,
         "days_since_purchase": None, "purchased_qty": None, "paid_unit_net": None, "is_matched": False,
         "original_store_id": None},
    ], order_by="return_id")


def test_match_respects_lookback(spark):
    returns = frb.prepare_returns(builders.stg_returns_df(spark, sample_rows.stg_returns_rows()[:1]))
    old_txns = builders.fact_sales_txn_df(spark).withColumn("sale_ts", F.col("sale_ts") - F.expr("INTERVAL 120 DAYS"))
    row = rows_as_dicts(frb.match_returns_to_sales(returns, old_txns, lookback_days=90))[0]
    assert row["is_matched"] is False and row["original_sale_dt"] is None
    assert row["original_txn_id"] == "TS01012024011400001"
    assert row["purchased_qty"] is None


@pytest.mark.parametrize("reason,refund,qty,purchased,paid,days,expected", [
    ("NO_RECEIPT", "159.98", 2, None, None, None, "NO_RECEIPT_HIGH_VALUE"),
    ("NO_RECEIPT", "99.99", 1, None, None, None, None),
    ("DEFECTIVE", "20.00", 3, 2, "10.00", 4, "QTY_EXCEEDS_PURCHASE"),
    ("DEFECTIVE", "25.00", 2, 2, "10.00", 4, "REFUND_EXCEEDS_PAID"),
    ("DEFECTIVE", "21.00", 2, 2, "10.00", 4, None),
    ("CHANGED_MIND", "10.00", 1, 1, "10.00", 95, "OUTSIDE_POLICY"),
])
def test_flag_fraud_suspects(spark, reason, refund, qty, purchased, paid, days, expected):
    schema = ("loyalty_id STRING, return_reason_cd STRING, refund_amt DECIMAL(18,2), return_qty INT, purchased_qty INT, "
              "paid_unit_net DECIMAL(18,2), days_since_purchase INT")
    frame = create_df(spark, [{"loyalty_id": None, "return_reason_cd": reason, "refund_amt": D(refund),
                               "return_qty": qty, "purchased_qty": purchased,
                               "paid_unit_net": D(paid) if paid else None, "days_since_purchase": days}], schema)
    row = rows_as_dicts(frb.flag_fraud_suspects(frame))[0]
    assert row["fraud_rule_cd"] == expected
    assert row["is_fraud_suspect"] is (expected is not None)


def test_serial_returners_count_each_return_once(spark):
    history = table_df(spark, Tables.FACT_RETURNS, [
        {"return_id": "RTN%09d" % i, "loyalty_id": "L000100200", "return_dt": "2024-01-%02d" % (5 + i)}
        for i in range(4)] + [{"return_id": "RTN000000099", "loyalty_id": "L000100200", "return_dt": "2023-11-01"}])
    current = create_df(spark, [{"return_id": "RTN000000003", "loyalty_id": "L000100200", "return_dt": "2024-01-15"},
                                {"return_id": "RTN000000010", "loyalty_id": "L000100200", "return_dt": "2024-01-15"}],
                        "return_id STRING, loyalty_id STRING, return_dt STRING")
    serial = rows_as_dicts(frb.serial_returners(history, current, "2024-01-15"))
    assert serial == [{"loyalty_id": "L000100200", "returns_in_window": 5}]
    assert frb.serial_returners(history, current, "2024-01-15", min_returns=6).count() == 0

    schema = ("loyalty_id STRING, return_reason_cd STRING, refund_amt DECIMAL(18,2), return_qty INT, "
              "purchased_qty INT, paid_unit_net DECIMAL(18,2), days_since_purchase INT")
    frame = create_df(spark, [{"loyalty_id": "L000100200", "return_reason_cd": "CHANGED_MIND", "refund_amt": D("5"),
                               "return_qty": 1}], schema)
    flagged = rows_as_dicts(frb.flag_fraud_suspects(frame, serial_df=frb.serial_returners(history, current,
                                                                                         "2024-01-15")))
    assert flagged[0]["fraud_rule_cd"] == "SERIAL_RETURNER"


def test_job_builds_canonical_fact_rows(spark, job_config, run_date):
    job = frb.FactReturnsBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark))
    result = job.run(raise_on_failure=True)
    assert result.status == "SUCCESS"
    from store_analytics.common.schema_registry import column_names
    written = captured[Tables.FACT_RETURNS]
    assert written.columns == column_names(Tables.FACT_RETURNS, include_partitions=True)
    assert_rows_equal(written, sample_rows.fact_returns_rows(), order_by="return_id", ignore_columns=("load_ts",))
    assert result.metrics["fact_returns"] == 4
    assert result.metrics["returns_fraud_suspects"] == 1
    assert result.metrics["fraud_no_receipt_high_value"] == 1
    assert result.metrics["returns_matched"] == 2
    assert result.metrics["returns_unmatched_reference"] == 1
    assert result.metrics["late_partitions"] == "-"


def test_job_picks_up_late_returns(spark, job_config, run_date):
    late = dict(sample_rows.stg_returns_rows()[2], return_id="RTN000900199", return_ts=dt(2024, 1, 13, 11, 0, 0),
                return_dt="2024-01-13", ingest_dt="2024-01-15")
    job = frb.FactReturnsBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, _frames(spark, sample_rows.stg_returns_rows() + [late]))
    result = job.run(raise_on_failure=True)
    assert result.metrics["late_partitions"] == "2024-01-13"
    days = sorted(r["return_dt"] for r in rows_as_dicts(captured[Tables.FACT_RETURNS].select("return_dt").distinct()))
    assert days == ["2024-01-13", "2024-01-15"]
    late_row = rows_as_dicts(captured[Tables.FACT_RETURNS].where("return_id = 'RTN000900199'"))[0]
    assert late_row["refund_amt_usd"] == (D("22.49") * D("0.74610162")).quantize(D("0.01"))


def test_job_unknown_store_is_blocking(spark, job_config, run_date):
    frames = _frames(spark)
    frames[Tables.DIM_STORE] = builders.dim_store_df(
        spark, [r for r in sample_rows.dim_store_rows() if r["store_id"] != "S0102"])
    job = frb.FactReturnsBuildJob(spark, job_config, run_date)
    captured = stub_job_io(job, frames)
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "FRT_STORE_SK"
    assert Tables.FACT_RETURNS not in captured


def test_job_configuration(spark, job_config, run_date):
    job = frb.FactReturnsBuildJob(spark, job_config, run_date, params={"late_arrivals": "false"})
    assert job.lookback_days == 90
    assert job.target_dates() == ["2024-01-15"]
    with pytest.raises(ConfigError):
        frb.FactReturnsBuildJob(spark, job_config, run_date, params={"lookback_days": "0"})
    assert frb.FactReturnsBuildJob.describe()["output_tables"] == [Tables.FACT_RETURNS]
