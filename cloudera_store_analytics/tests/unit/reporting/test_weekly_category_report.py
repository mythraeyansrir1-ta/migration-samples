"""Unit tests for reporting.weekly_category_report (uses the real CategoryPerformanceAnalyzer)."""
import datetime

import pytest

from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.weekly_category_report import WeeklyCategoryReportJob

pytestmark = pytest.mark.spark

SATURDAY = datetime.date(2024, 1, 13)
WEEKS = {"current": "2024-01-07", "prior": "2023-12-31", "ly": "2023-01-08"}
CATEGORIES = (("D10", "GROCERY", "C1010", "Fresh Produce"), ("D10", "GROCERY", "C1020", "Dairy"),
              ("D30", "APPAREL", "C3010", "Womens"))
# (category, region) -> (current, prior, ly) net amounts
NET = {
    ("C1010", "R01"): (1200.0, 1000.0, 1000.0), ("C1010", "R02"): (800.0, 800.0, 900.0),
    ("C1020", "R01"): (500.0, 1000.0, 450.0), ("C1020", "R02"): (500.0, 500.0, 500.0),
    ("C3010", "R01"): (300.0, 300.0, 200.0), ("C3010", "R02"): (100.0, 100.0, 100.0),
}


def _rows():
    rows = []
    for dept_cd, dept_name, category_cd, category_name in CATEGORIES:
        for region in ("R01", "R02"):
            for position, label in enumerate(("current", "prior", "ly")):
                net = NET[(category_cd, region)][position]
                margin_rate = 0.2 if category_cd == "C3010" else 0.33
                rows.append({"dept_cd": dept_cd, "dept_name": dept_name, "category_cd": category_cd,
                             "category_name": category_name, "region_cd": region, "channel": "STORE",
                             "net_amt": net, "units": int(net / 5), "margin_amt": round(net * margin_rate, 2),
                             "promo_net_amt": round(net * 0.1, 2), "return_amt": round(net * 0.02, 2),
                             "stockout_rate": 0.08 if category_cd == "C1020" else 0.01,
                             "week_start_dt": WEEKS[label]})
    return rows


def _job(spark, job_config, tmp_path, run_date=SATURDAY, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false"}
    base.update(params)
    job = WeeklyCategoryReportJob(spark, job_config, run_date, params=base)
    stub_job_io(job, {Tables.MART_WEEKLY_CATEGORY_PERFORMANCE: table_df(spark, Tables.MART_WEEKLY_CATEGORY_PERFORMANCE,
                                                                        _rows())})
    return job


def test_week_resolution(spark, job_config, tmp_path):
    assert _job(spark, job_config, tmp_path).week_start_date == datetime.date(2024, 1, 7)
    job = _job(spark, job_config, tmp_path, week_start_dt="2023-12-31")
    assert job.week_start_date == datetime.date(2023, 12, 31)


def test_build_report_sections(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path).build_report()
    assert document.metadata["week_start_dt"] == "2024-01-07"
    names = [t.name for t in document.tables]
    assert names == ["departments", "categories", "top_movers", "region_heatmap", "watch_list"]
    categories = dict((r["category_cd"], r) for r in document.table("categories").rows)
    assert categories["C1010"]["wow_growth_pct"] == pytest.approx(11.11, abs=0.01)
    assert categories["C1020"]["performance_flag"] == "ALERT"  # -33 % week over week
    assert categories["C3010"]["margin_status"] == "RED"
    movers = [r["category_cd"] for r in document.table("top_movers").rows]
    assert movers[0] == "C1020"
    kpis = dict((k["label"], k) for k in document.kpis)
    assert kpis["Net sales"]["value"] == pytest.approx(3400.0)
    assert kpis["Categories on alert"]["value"] == 1


def test_region_heatmap_and_watch_list(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path).build_report()
    heatmap = dict((r["dept_cd"], r) for r in document.table("region_heatmap").rows)
    assert heatmap["D10"]["R01"] == pytest.approx((1700.0 / 1450.0 - 1) * 100, abs=0.1)
    assert heatmap["D30"]["R02"] == pytest.approx(0.0)
    watch = dict((r["category_cd"], r) for r in document.table("watch_list").rows)
    assert watch["C1020"]["status"] == "RED"
    assert "stock-outs" in watch["C1020"]["reasons"]
    assert "margin" in watch["C3010"]["reasons"]
    assert "C1010" not in watch


def test_region_filter(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path, regions="R02").build_report()
    kpis = dict((k["label"], k["value"]) for k in document.kpis)
    assert kpis["Net sales"] == pytest.approx(1400.0)
    with pytest.raises(ValueError):
        _job(spark, job_config, tmp_path, regions="R09").build_report()


def test_run_gated_on_week_end(spark, job_config, tmp_path):
    monday = _job(spark, job_config, tmp_path, run_date=datetime.date(2024, 1, 15))
    assert monday.run().status == "SKIPPED"
    result = _job(spark, job_config, tmp_path).run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["watch_list"] == 2


def test_empty_week_skips(spark, job_config, tmp_path):
    job = _job(spark, job_config, tmp_path, week_start_dt="2022-06-05")
    assert job.run().status == "SKIPPED"
