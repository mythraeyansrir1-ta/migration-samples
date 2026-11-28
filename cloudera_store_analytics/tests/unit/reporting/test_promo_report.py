"""Unit tests for reporting.promo_report."""
import datetime

import pytest

from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.promo_report import PromoReportJob

pytestmark = pytest.mark.spark

SATURDAY = datetime.date(2024, 1, 13)


def _row(promo_id, promo_type, month, region, category, baseline_units, incremental_units, margin, cost, funding,
         band, halo=0.0, cannibal=0.0):
    return {"promo_id": promo_id, "promo_name": "Promo %s" % promo_id[-3:], "promo_type": promo_type,
            "category_cd": category, "region_cd": region, "promo_days": 14, "baseline_units": baseline_units,
            "promo_units": int(baseline_units + incremental_units), "incremental_units": incremental_units,
            "uplift_pct": incremental_units / baseline_units * 100 if baseline_units else None,
            "baseline_net_amt": baseline_units * 4.0, "promo_net_amt": (baseline_units + incremental_units) * 3.5,
            "incremental_net_amt": incremental_units * 3.5, "incremental_margin_amt": margin,
            "discount_cost_amt": cost, "supplier_funding_amt": funding, "roi": None, "halo_net_amt": halo,
            "cannibalization_net_amt": cannibal, "post_promo_dip_pct": -2.5, "avg_elasticity": -1.4,
            "effectiveness_band": band, "promo_end_month": month}


def _rows():
    return [
        _row("PRM000101", "PCT_OFF", "2024-01", "R01", "C1010", 1000, 400, 900.0, 500.0, 100.0, "HIGHLY_EFFECTIVE",
             halo=200.0, cannibal=50.0),
        _row("PRM000101", "PCT_OFF", "2024-01", "R02", "C1010", 500, 100, 200.0, 250.0, 50.0, "HIGHLY_EFFECTIVE"),
        _row("PRM000102", "BOGO", "2023-12", "R01", "C1020", 800, 100, 100.0, 600.0, 0.0, "INEFFECTIVE",
             cannibal=150.0),
        _row("PRM000103", "AMT_OFF", "2023-12", "R03", "C5010", 300, 60, 260.0, 200.0, 0.0, "EFFECTIVE"),
        _row("PRM000199", "BUNDLE", "2023-10", "R01", "C2010", 300, 60, 260.0, 200.0, 0.0, "EFFECTIVE"),
    ]


def _job(spark, job_config, tmp_path, run_date=SATURDAY, rows=None, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false"}
    base.update(params)
    job = PromoReportJob(spark, job_config, run_date, params=base)
    job.captured = stub_job_io(job, {Tables.MART_PROMO_EFFECTIVENESS: table_df(
        spark, Tables.MART_PROMO_EFFECTIVENESS, _rows() if rows is None else rows)})
    return job


def test_months_window(spark, job_config, tmp_path):
    assert _job(spark, job_config, tmp_path).months() == ["2023-12", "2024-01"]
    assert _job(spark, job_config, tmp_path, lookback_months="2").months() == ["2023-11", "2023-12", "2024-01"]


def test_build_report(spark, job_config, tmp_path):
    job = _job(spark, job_config, tmp_path)
    document = job.build_report()
    assert job.captured.reads[0][1] == {"promo_end_month": ["2023-12", "2024-01"]}
    promos = dict((r["promo_id"], r) for r in document.table("promotions").rows)
    assert set(promos) == {"PRM000101", "PRM000102", "PRM000103"}
    # ROI from summed amounts: (900 + 200 + 100 + 50) / (500 + 250)
    assert promos["PRM000101"]["roi"] == pytest.approx(1250.0 / 750.0, abs=0.001)
    assert promos["PRM000101"]["roi_status"] == "GREEN"
    assert promos["PRM000101"]["uplift_pct"] == pytest.approx(500.0 / 1500 * 100, abs=0.01)
    assert promos["PRM000101"]["net_halo_amt"] == pytest.approx(150.0)
    assert promos["PRM000102"]["roi_status"] == "RED"
    assert [r["promo_id"] for r in document.table("worst_roi").rows] == ["PRM000102"]
    assert [r["promo_id"] for r in document.table("best_roi").rows][0] == "PRM000101"
    detail = document.table("worst_detail").rows
    assert [(r["promo_id"], r["region_cd"]) for r in detail] == [("PRM000102", "R01")]
    bands = dict((r["effectiveness_band"], r["promos"]) for r in document.table("bands").rows)
    assert bands == {"HIGHLY_EFFECTIVE": 1, "EFFECTIVE": 1, "MARGINAL": 0, "INEFFECTIVE": 1, "INSUFFICIENT_DATA": 0}
    kpis = dict((k["label"], k) for k in document.kpis)
    assert kpis["Promotions"]["value"] == 3
    assert kpis["Blended ROI"]["value"] == pytest.approx((1460.0 + 150.0) / 1550.0)


def test_promo_type_filter(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path, promo_types="BOGO,AMT_OFF").build_report()
    assert {r["promo_type"] for r in document.table("by_promo_type").rows} == {"BOGO", "AMT_OFF"}


def test_weekly_gate_and_run(spark, job_config, tmp_path):
    assert _job(spark, job_config, tmp_path, run_date=datetime.date(2024, 1, 15)).run().status == "SKIPPED"
    result = _job(spark, job_config, tmp_path).run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["loss_making_promotions"] == 1


def test_no_promotions_skips(spark, job_config, tmp_path):
    assert _job(spark, job_config, tmp_path, rows=[]).run().status == "SKIPPED"
