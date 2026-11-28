"""Unit tests for reporting.daily_sales_report (Spark and Impala flash engines)."""
import datetime

import pytest

from sa_testkit.spark_helpers import stub_job_io
from store_analytics.common import impala_utils
from store_analytics.common.date_utils import fiscal_period_info
from store_analytics.common.exceptions import ExternalCommandError
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.daily_sales_report import DailySalesReportJob

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)
STORES = (("S0101", "Harbor Point Hyper", "R01", "HYPER"),
          ("S0102", "Harbor Express", "R01", "EXPRESS"),
          ("S0103", "Prairie Center", "R02", "SUPER"))


def _mart_rows():
    rows = []
    day = datetime.date(2023, 12, 8)
    while day <= RUN_DATE:
        for index, (store_id, name, region, fmt) in enumerate(STORES):
            net = 1000.0 + (day.toordinal() % 5) * 10 + index * 100
            txn = 50
            if day == RUN_DATE and store_id == "S0103":
                net = 100.0
            if day == RUN_DATE and store_id == "S0102":
                net, txn = 0.0, 0
            rows.append({"store_id": store_id, "store_name": name, "region_cd": region, "district_cd": "DS001",
                         "store_format": fmt, "channel": "STORE", "txn_count": txn, "unit_count": txn * 3,
                         "net_amt": net, "margin_amt": round(net * 0.3, 2), "return_amt": 0,
                         "ly_net_amt": 1000.0 + index * 100, "loyalty_txn_pct": 60.0,
                         "sale_dt": day.strftime("%Y-%m-%d")})
        rows.append({"store_id": "S0900", "store_name": "Online DC", "region_cd": "ONL", "district_cd": "DS900",
                     "store_format": "ONLINE_DC", "channel": "WEB", "txn_count": 20, "net_amt": 500.0,
                     "margin_amt": 150.0, "return_amt": 10.0, "ly_net_amt": None, "loyalty_txn_pct": 40.0,
                     "sale_dt": day.strftime("%Y-%m-%d")})
        day += datetime.timedelta(days=1)
    return rows


@pytest.fixture(scope="module")
def mart_df(spark):
    from sa_testkit.spark_helpers import table_df
    return table_df(spark, Tables.MART_DAILY_STORE_SALES, _mart_rows()).cache()


def _job(spark, job_config, tmp_path, mart_df, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false"}
    base.update(params)
    job = DailySalesReportJob(spark, job_config, RUN_DATE, params=base)
    stub_job_io(job, {Tables.MART_DAILY_STORE_SALES: mart_df})
    return job


def test_spark_engine_flash(spark, job_config, tmp_path, mart_df):
    job = _job(spark, job_config, tmp_path, mart_df, engine="spark")
    document = job.build_report()
    assert document.metadata["flash_engine"] == "spark"
    stores = dict((r["store_id"], r) for r in document.table("store_flash").rows)
    assert stores["S0102"]["exception_flag"] == "NO_TRANSACTIONS"
    assert stores["S0103"]["exception_flag"] == "DOWN_20PCT_VS_LY"
    assert stores["S0101"]["exception_flag"] is None
    assert stores["S0900"]["exception_flag"] is None  # ONLINE_DC never flagged for zero txns
    assert stores["S0101"]["rank_in_region"] == 1 and stores["S0102"]["rank_in_region"] == 2
    expected_wtd = sum(r["net_amt"] for r in _mart_rows()
                       if r["store_id"] == "S0101" and r["sale_dt"] >= "2024-01-14")
    assert stores["S0101"]["wtd_net_amt"] == pytest.approx(expected_wtd)
    period_start = fiscal_period_info(RUN_DATE).period_start.strftime("%Y-%m-%d")
    expected_ptd = sum(r["net_amt"] for r in _mart_rows() if r["store_id"] == "S0103" and r["sale_dt"] >= period_start)
    assert stores["S0103"]["ptd_net_amt"] == pytest.approx(expected_ptd)
    regions = document.table("region_summary").rows
    assert regions[0]["row_type"] == "CHAIN"
    chain_net = sum(r["day_net_amt"] for r in stores.values())
    assert regions[0]["day_net_amt"] == pytest.approx(chain_net)
    r01 = [r for r in regions if r["region_cd"] == "R01"][0]
    assert r01["exception_flag"] == "1 store exception(s): NO_TRANSACTIONS"
    assert len(document.table("store_exceptions")) == 2


def test_spark_engine_other_sections(spark, job_config, tmp_path, mart_df):
    document = _job(spark, job_config, tmp_path, mart_df, engine="spark").build_report()
    mix = dict((r["channel"], r) for r in document.table("channel_mix").rows)
    assert set(mix) == {"STORE", "WEB"}
    assert float(mix["STORE"]["share_pct"]) + float(mix["WEB"]["share_pct"]) == pytest.approx(100.0, abs=0.02)
    weekly = document.table("week_over_week")
    assert weekly.title.startswith("Week starting 2024-01-07")
    s0101 = [r for r in weekly.rows if r["store_id"] == "S0101"][0]
    assert s0101["days_in_week"] == 7 and s0101["prev_week_net_amt"] is not None
    flagged = [r["store_id"] for r in document.table("sales_anomalies").rows]
    assert "S0103" in flagged and "S0101" not in flagged


def test_run_end_to_end(spark, job_config, tmp_path, mart_df):
    result = _job(spark, job_config, tmp_path, mart_df, engine="spark").run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["store_exceptions"] == 2
    assert result.metrics["flash_engine"] == "spark"


def _delimited(header, rows):
    return "\n".join(["\t".join(header)] + ["\t".join("NULL" if v is None else str(v) for v in r) for r in rows])


def test_impala_engine_renders_sql_and_parses(spark, job_config, tmp_path, mart_df, monkeypatch):
    queries = []

    def fake_query(query, config=None, dry_run=False, delimited=False):
        queries.append(query)
        if "v_store_sales_wow" in query:
            return _delimited(["week_start_dt", "store_id", "store_name", "region_cd", "channel", "days_in_week",
                               "net_amt", "prev_week_net_amt", "wow_growth_pct", "yoy_growth_pct", "txn_count",
                               "avg_ticket", "margin_pct"],
                              [["2024-01-07", "S0101", "Harbor Point Hyper", "R01", "STORE", 7, 7100.5, 7000,
                                1.44, 2.1, 350, 20.29, 30.0]])
        header = ["row_type", "region_cd", "region_name", "store_id", "store_name", "store_format", "day_net_amt",
                  "day_ly_net_amt", "day_yoy_pct", "day_txn_count", "day_avg_ticket", "day_margin_pct",
                  "wtd_net_amt", "wtd_yoy_pct", "ptd_net_amt", "ptd_yoy_pct", "rank_in_region", "exception_flag"]
        return _delimited(header, [
            ["CHAIN", "ALL", "SynthMart chain", None, "Chain total", None, 2100, 2000, 5, 100, 21, 30, 4200, 5, 20000,
             4, None, ""],
            ["REGION", "R01", "Harbor", None, "Region R01 total", None, 2100, 2000, 5, 100, 21, 30, 4200, 5, 20000, 4,
             None, ""],
            ["STORE", "R01", "Harbor", "S0101", "Harbor Point Hyper", "HYPER", 2100, 2000, 5, 100, 21, 30, 4200, 5,
             20000, 4, 1, ""],
        ])

    monkeypatch.setattr(impala_utils, "run_impala_query", fake_query)
    job = _job(spark, job_config, tmp_path, mart_df, engine="impala")
    document = job.build_report()
    assert document.metadata["flash_engine"] == "impala"
    flash_sql = queries[0]
    assert "synth_mart.daily_store_sales" in flash_sql and "'2024-01-15'" in flash_sql
    assert "${hivevar" not in flash_sql and "-- impala_daily_flash_sales" not in flash_sql
    store = document.table("store_flash").rows[0]
    assert store["day_net_amt"] == 2100 and store["rank_in_region"] == 1 and store["exception_flag"] is None
    assert "WHERE week_start_dt = '2024-01-07'" in queries[1]
    assert document.table("week_over_week").rows[0]["net_amt"] == pytest.approx(7100.5)


def test_impala_failure_falls_back_to_spark(spark, job_config, tmp_path, mart_df, monkeypatch):
    def failing(query, config=None, dry_run=False, delimited=False):
        raise ExternalCommandError("impala-shell exited with code 1", cmd=["impala-shell"])

    monkeypatch.setattr(impala_utils, "run_impala_query", failing)
    job = _job(spark, job_config, tmp_path, mart_df, engine="impala")
    document = job.build_report()
    assert document.metadata["flash_engine"] == "spark"
    assert job.metrics["impala_fallbacks"] == 1
    assert len(document.table("week_over_week")) > 0


def test_impala_failure_without_fallback_fails(spark, job_config, tmp_path, mart_df, monkeypatch):
    monkeypatch.setattr(impala_utils, "run_impala_query",
                        lambda *a, **k: (_ for _ in ()).throw(ExternalCommandError("down")))
    result = _job(spark, job_config, tmp_path, mart_df, engine="impala", fallback_to_spark="false").run()
    assert result.status == "FAILED"


def test_no_rows_skips(spark, job_config, tmp_path):
    from sa_testkit.spark_helpers import table_df
    job = DailySalesReportJob(spark, job_config, RUN_DATE, params={"engine": "spark", "distribute": "false",
                                                                   "export_to_hdfs": "false",
                                                                   "local_output_dir": str(tmp_path)})
    stub_job_io(job, {Tables.MART_DAILY_STORE_SALES: table_df(spark, Tables.MART_DAILY_STORE_SALES, [])})
    assert job.run().status == "SKIPPED"


def test_exception_flag_rules():
    flag = DailySalesReportJob.exception_flag
    assert flag({"day_net_amt": 900, "day_ly_net_amt": None, "day_txn_count": 10,
                 "same_weekday_avg_net_amt": 1500}) == "DOWN_30PCT_VS_4WK"
    assert flag({"day_net_amt": 1000, "day_ly_net_amt": 1000, "day_txn_count": 10, "day_margin_amt": 50}) == \
        "MARGIN_OUTLIER"
    assert flag({"day_net_amt": 1000, "day_ly_net_amt": 1000, "day_txn_count": 10, "day_margin_amt": 300,
                 "day_return_amt": 300}) == "HIGH_RETURNS"
    assert flag({"day_net_amt": 1000, "day_ly_net_amt": 1000, "day_txn_count": 10, "day_margin_amt": 300,
                 "day_return_amt": 10}) is None
