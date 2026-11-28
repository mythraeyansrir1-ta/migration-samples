"""
Stage -> core for the daily_sales pipeline: the staged sample receipts and orders of
2024-01-14/15 go through FactSalesBuildJob and must come out exactly as the canonical fact
rows in sa_testkit.sample_rows (which are computed with the pure-Python business rules).

The 2024-01-15 run must also rebuild 2024-01-14, because receipt TS01022024011400002 of that
business date arrived with the 2024-01-15 file.
"""
import collections
import datetime

import pytest

from store_analytics.common.table_registry import Tables

from sa_testkit import builders, sample_rows
from sa_testkit.spark_helpers import assert_rows_equal, rows_as_dicts, stub_job_io

pytestmark = [pytest.mark.spark, pytest.mark.integration]

LoadWindow = collections.namedtuple("LoadWindow", "start_date end_date")


class WatermarkStore(object):
    """Stands in for IncrementalLoadManager: the last run processed ingest date 2024-01-14."""

    def __init__(self, last_value="2024-01-14"):
        self.values = {"build_fact_sales": last_value}
        self.window_requests = []

    def get_watermark(self, job_name):
        return self.values.get(job_name)

    def set_watermark(self, job_name, value, run_id=None):
        self.values[job_name] = value

    def compute_load_window(self, job_name, run_date, lookback_days=0, max_days=31):
        self.window_requests.append((job_name, run_date, lookback_days, max_days))
        last = datetime.datetime.strptime(self.values[job_name], "%Y-%m-%d").date()
        return LoadWindow(last + datetime.timedelta(days=1), run_date)


@pytest.fixture(scope="module")
def stage_frames(spark):
    return builders.frames_for(spark, (
        Tables.STG_POS_TRANSACTIONS, Tables.STG_POS_LINE_ITEMS, Tables.STG_ECOM_ORDERS, Tables.DIM_STORE,
        Tables.DIM_PRODUCT, Tables.DIM_CUSTOMER, Tables.DIM_PROMOTION, Tables.DIM_DATE, Tables.STG_FX_RATES))


def _run(spark, job_config, run_date, frames, params=None, watermarks=None):
    from store_analytics.engineering.core.fact_sales_builder import FactSalesBuildJob

    job = FactSalesBuildJob(spark, job_config, run_date, params=params or {})
    job._load_manager = watermarks or WatermarkStore()
    captured = stub_job_io(job, frames)
    result = job.run(raise_on_failure=True)
    return job, result, captured


def test_daily_run_matches_canonical_fact_rows(spark, job_config, run_date, stage_frames, fake_hdfs):
    from store_analytics.engineering.incremental_load_manager import IncrementalLoadManager

    watermarks = IncrementalLoadManager(job_config)
    watermarks.set_watermark("build_fact_sales", "2024-01-14", run_id="seed")
    job, result, captured = _run(spark, job_config, run_date, stage_frames, watermarks=watermarks)

    assert result.status == "SUCCESS"
    assert result.metrics["load_window"] == "2024-01-15..2024-01-15"
    assert result.metrics["late_partitions"] == "2024-01-14"
    assert result.metrics["late_arrival.late_rows"] == 1
    assert result.metrics["partitions_built"] == 2
    assert IncrementalLoadManager(job_config).get_watermark("build_fact_sales") == datetime.date(2024, 1, 15)

    expected_lines = sample_rows.fact_sales_line_rows()
    assert_rows_equal(captured[Tables.FACT_SALES_LINE], expected_lines, order_by="sales_line_id",
                      ignore_columns=("load_ts",))
    expected_txns = sample_rows.fact_sales_txn_rows()
    assert_rows_equal(captured[Tables.FACT_SALES_TXN], expected_txns, order_by="txn_id",
                      ignore_columns=("load_ts",))


def test_output_layout_and_partition_coverage(spark, job_config, run_date, stage_frames):
    _, result, captured = _run(spark, job_config, run_date, stage_frames)
    lines = captured[Tables.FACT_SALES_LINE]
    from store_analytics.common.schema_registry import column_names

    assert lines.columns == column_names(Tables.FACT_SALES_LINE, include_partitions=True)
    assert captured[Tables.FACT_SALES_TXN].columns == column_names(Tables.FACT_SALES_TXN, include_partitions=True)
    per_day = dict((r["sale_dt"], r["count"]) for r in rows_as_dicts(lines.groupBy("sale_dt").count()))
    expected_per_day = collections.Counter(r["sale_dt"] for r in sample_rows.fact_sales_line_rows())
    assert per_day == dict(expected_per_day) == {"2024-01-14": 11, "2024-01-15": 17}
    # the late receipt is flagged, the on-time receipts of the same day are not
    late = rows_as_dicts(lines.where("is_late_arrival").select("txn_id").distinct())
    assert late == [{"txn_id": "TS01022024011400002"}]
    assert result.metrics["recon_mismatches"] == 0
    # 13 receipts minus the VOID, plus the two shipped web/app orders
    assert result.metrics["fact_txns"] == len(sample_rows.fact_sales_txn_rows()) == 14


def test_totals_tie_out_between_line_and_txn_facts(spark, job_config, run_date, stage_frames):
    _, _, captured = _run(spark, job_config, run_date, stage_frames)
    line_totals = captured[Tables.FACT_SALES_LINE].groupBy("sale_dt").sum("net_amt", "tax_amt", "net_amt_usd")
    txn_totals = captured[Tables.FACT_SALES_TXN].groupBy("sale_dt").sum("net_amt", "tax_amt", "net_amt_usd")
    left = dict((r["sale_dt"], r) for r in rows_as_dicts(line_totals))
    right = dict((r["sale_dt"], r) for r in rows_as_dicts(txn_totals))
    assert sorted(left) == sorted(right) == ["2024-01-14", "2024-01-15"]
    for day in left:
        for column in ("sum(net_amt)", "sum(tax_amt)", "sum(net_amt_usd)"):
            assert left[day][column] == right[day][column], (day, column)


def test_rerun_without_late_arrivals_only_touches_the_run_date(spark, job_config, run_date, stage_frames):
    _, result, captured = _run(spark, job_config, run_date, stage_frames, params={"late_arrivals": "false"})
    days = [r["sale_dt"] for r in rows_as_dicts(captured[Tables.FACT_SALES_TXN].select("sale_dt").distinct())]
    assert days == ["2024-01-15"]
    assert result.metrics["partitions_built"] == 1
    expected = [r for r in sample_rows.fact_sales_txn_rows() if r["sale_dt"] == "2024-01-15"]
    assert_rows_equal(captured[Tables.FACT_SALES_TXN], expected, order_by="txn_id", ignore_columns=("load_ts",))
