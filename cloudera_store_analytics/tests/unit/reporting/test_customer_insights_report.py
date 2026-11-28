"""Unit tests for reporting.customer_insights_report."""
import datetime

import pytest

from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.customer_insights_report import CustomerInsightsReportJob

pytestmark = pytest.mark.spark

SATURDAY = datetime.date(2024, 1, 13)
SNAPSHOT = "2024-01-13"

# loyalty_id suffix, segment, risk band, tier, region, channel, decile, monetary, ltv, opt-in, nba
CUSTOMERS = [
    (1, "CHAMPIONS", "LOW", "PLATINUM", "R01", "STORE", 10, 4200.0, 9100.0, True, "VIP_EARLY_ACCESS"),
    (2, "CHAMPIONS", "LOW", "GOLD", "R01", "WEB", 9, 3100.0, 7000.0, True, "VIP_EARLY_ACCESS"),
    (3, "LOYAL", "MEDIUM", "GOLD", "R02", "STORE", 8, 1900.0, 4100.0, False, "CROSS_SELL_CATEGORY"),
    (4, "AT_RISK", "HIGH", "SILVER", "R02", "APP", 5, 800.0, 1500.0, True, "WINBACK_OFFER"),
    (5, "AT_RISK", "CRITICAL", "BASIC", "R03", "STORE", 3, 300.0, 400.0, True, "WINBACK_OFFER"),
    (6, "NEW", "MEDIUM", "BASIC", "R04", "WEB", 4, 150.0, 900.0, False, "ONBOARDING_SERIES"),
    (7, "LOST", "CRITICAL", "BASIC", "R01", "STORE", 1, 20.0, 50.0, True, "NO_ACTION"),
    (8, "LOYAL", "LOW", "SILVER", "R01", "STORE", 7, 1500.0, 3300.0, None, "CROSS_SELL_CATEGORY"),
]


def _customer_rows(snapshot=SNAPSHOT):
    rows = []
    for (n, segment, band, tier, region, channel, decile, monetary, ltv, opt_in, nba) in CUSTOMERS:
        rows.append({"customer_sk": 1000 + n, "loyalty_id": "L%09d" % n, "customer_ref": "CRM%08d" % n,
                     "age_band": "35-44", "gender_cd": "U", "region_cd": region, "preferred_store_id": "S0101",
                     "loyalty_tier": tier, "tenure_days": 400, "rfm_segment": segment, "r_score": 3, "f_score": 3,
                     "m_score": 3, "monetary_365d": monetary, "frequency_365d": 12, "preferred_channel": channel,
                     "top_category_cd": "C1010", "promo_purchase_ratio": 0.25, "return_rate_365d": 0.04,
                     "web_conversion_rate_90d": 0.03 if channel != "STORE" else None, "cart_abandon_rate_30d": 0.5,
                     "points_balance": 1200, "predicted_ltv_36m": ltv, "ltv_decile": decile,
                     "churn_score": {"LOW": 0.1, "MEDIUM": 0.4, "HIGH": 0.65, "CRITICAL": 0.9}[band],
                     "churn_risk_band": band, "propensity_top_category": "GROCERY", "propensity_top_score": 0.7,
                     "customer_segment": "CORE", "marketing_opt_in": opt_in, "next_best_action": nba,
                     "snapshot_dt": snapshot})
    return rows


def _score_rows():
    rows = []
    for n, band in ((1, "LOW"), (2, "LOW"), (4, "HIGH"), (5, "CRITICAL")):
        rows.append({"customer_sk": 1000 + n, "loyalty_id": "L%09d" % n, "model_name": "churn_gbt",
                     "model_version": "4.2.0", "score": 0.2 if band == "LOW" else 0.85, "score_band": band,
                     "is_champion": True, "score_dt": SNAPSHOT, "model_family": "churn"})
    return rows


def _job(spark, job_config, tmp_path, customers=None, scores=None, run_date=SATURDAY, **params):
    base = {"local_output_dir": str(tmp_path), "export_to_hdfs": "false", "distribute": "false"}
    base.update(params)
    job = CustomerInsightsReportJob(spark, job_config, run_date, params=base)
    stub_job_io(job, {
        Tables.MART_CUSTOMER_360: table_df(spark, Tables.MART_CUSTOMER_360,
                                           _customer_rows() if customers is None else customers),
        Tables.MART_CUSTOMER_MODEL_SCORES: table_df(spark, Tables.MART_CUSTOMER_MODEL_SCORES,
                                                    _score_rows() if scores is None else scores),
    })
    return job


def test_load_snapshot_uses_latest_partition(spark, job_config, tmp_path):
    older = _customer_rows("2024-01-06")[:2]
    pdf, snapshot = _job(spark, job_config, tmp_path, customers=_customer_rows() + older).load_snapshot()
    assert snapshot == SNAPSHOT
    assert len(pdf) == len(CUSTOMERS)
    assert pdf["monetary_365d"].dtype.kind == "f"


def test_build_report_profiles(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path).build_report()
    kpis = dict((k["label"], k) for k in document.kpis)
    assert kpis["Customers"]["value"] == 8
    assert kpis["High/critical churn risk"]["value"] == pytest.approx(37.5)
    assert kpis["High/critical churn risk"]["status"] == "RED"
    assert kpis["Marketing opt-in"]["value"] == pytest.approx(62.5)
    profile = [r["rfm_segment"] for r in document.table("segment_profile").rows]
    assert profile == ["CHAMPIONS", "LOYAL", "NEW", "AT_RISK", "LOST"]
    champions = document.table("segment_profile").rows[0]
    assert champions["customers"] == 2 and champions["share_pct"] == pytest.approx(25.0)
    matrix = dict((r["rfm_segment"], r) for r in document.table("segment_x_risk").rows)
    assert matrix["AT_RISK"]["HIGH"] == pytest.approx(50.0) and matrix["AT_RISK"]["CRITICAL"] == pytest.approx(50.0)
    deciles = document.table("ltv_deciles").rows
    assert deciles[0]["ltv_decile"] == 10 and deciles[-1]["cumulative_value_pct"] == pytest.approx(100.0)
    tiers = dict((r["region_cd"], r) for r in document.table("tier_by_region").rows)
    assert tiers["R01"]["total"] == 4 and tiers["R01"]["PLATINUM"] == 1
    actions = dict((r["next_best_action"], r) for r in document.table("next_best_actions").rows)
    assert actions["WINBACK_OFFER"]["contactable"] == 2
    assert actions["CROSS_SELL_CATEGORY"]["contactable"] == 0
    scores = document.table("model_scores").rows
    assert sum(r["customers"] for r in scores) == 4


def test_no_identifiers_in_outputs(spark, job_config, tmp_path):
    document = _job(spark, job_config, tmp_path).build_report()
    for table in document.tables:
        assert "loyalty_id" not in table.columns and "customer_ref" not in table.columns


def test_run_and_missing_scores(spark, job_config, tmp_path):
    result = _job(spark, job_config, tmp_path, scores=[]).run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["customers_profiled"] == 8


def test_stale_snapshot_skips(spark, job_config, tmp_path):
    job = _job(spark, job_config, tmp_path, customers=_customer_rows("2023-12-20"))
    assert job.run().status == "SKIPPED"
