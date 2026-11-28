"""Tests for store_analytics.monitoring.model_drift_monitor (model registry replaced by a stub)."""
import datetime
import math

import pytest

from sa_testkit.fakes import FakeAlertManager
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df
from store_analytics.common.constants import DQ_FAIL, DQ_PASS, DQ_WARN, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.monitoring import alerting
from store_analytics.monitoring import model_drift_monitor as mdm
from store_analytics.monitoring.model_drift_monitor import ModelDriftMonitorJob

RUN_DATE = datetime.date(2024, 1, 15)
TODAY = "2024-01-15"
BASELINE = "2023-12-18"


class StubSpec(object):
    def __init__(self, name, family, champion_version, features, settings=None):
        self.name = name
        self.family = family
        self.champion_version = champion_version
        self.features = list(features)
        self.settings = dict(settings or {})

    def get(self, key, default=None):
        value = self.settings.get(key, default)
        return default if value is None else value


class StubRegistry(object):
    def __init__(self, specs):
        self.specs = specs

    def models_for_family(self, family):
        return [s for s in self.specs if s.family == family]


def band(score):
    return "CRITICAL" if score >= 0.8 else "HIGH" if score >= 0.6 else "MEDIUM" if score >= 0.35 else "LOW"


def score_rows(n, score_dt, shift, version="4.2.0"):
    rows = []
    for i in range(n):
        score = min(0.999, (i % 50) / 100.0 + shift)
        rows.append({"customer_sk": i + 1, "loyalty_id": "L%09d" % (i + 1), "model_name": "churn_gbt",
                     "model_version": version, "score": score, "score_band": band(score), "is_champion": True,
                     "score_dt": score_dt, "model_family": "churn"})
    return rows


def rfm_rows(n, snapshot_dt, null_every=None):
    rows = []
    for i in range(n):
        frequency = None if null_every and i % null_every == 0 else (i % 12) + 1
        rows.append({"customer_sk": i + 1, "loyalty_id": "L%09d" % (i + 1), "recency_days": (i * 7) % 120,
                     "frequency_365d": frequency, "snapshot_dt": snapshot_dt})
    return rows


@pytest.fixture
def frames(spark):
    scores = score_rows(200, TODAY, 0.45) + score_rows(250, BASELINE, 0.0) + \
        score_rows(30, TODAY, 0.9, version="5.0.0-rc1")
    behavior = [{"customer_sk": i + 1, "web_sessions_30d": i % 9, "snapshot_dt": TODAY} for i in range(100)]
    return {
        Tables.MART_CUSTOMER_MODEL_SCORES: table_df(spark, Tables.MART_CUSTOMER_MODEL_SCORES, scores),
        Tables.FEAT_CUSTOMER_RFM_DAILY: table_df(spark, Tables.FEAT_CUSTOMER_RFM_DAILY,
                                                 rfm_rows(200, TODAY, null_every=5) + rfm_rows(200, BASELINE)),
        Tables.FEAT_CUSTOMER_BEHAVIOR: table_df(spark, Tables.FEAT_CUSTOMER_BEHAVIOR, behavior),
        Tables.MART_DEMAND_FORECAST: table_df(spark, Tables.MART_DEMAND_FORECAST, []),
    }


@pytest.fixture
def alerts(monkeypatch):
    fake = FakeAlertManager()
    monkeypatch.setattr(alerting, "AlertManager", lambda config, dry_run=False: fake)
    return fake


def make_job(spark, job_config, frames, params=None, specs=None):
    job = ModelDriftMonitorJob(spark, job_config, RUN_DATE, params=params)
    job._registry = StubRegistry(specs if specs is not None else [
        StubSpec("churn_gbt", "churn", "4.2.0", ["recency_days", "frequency_365d", "web_sessions_30d",
                                                 "customer_sk", "pref_channel_web"]),
        StubSpec("propensity_category", "propensity", "2.3.1", ["recency_days"]),
    ])
    captured = stub_job_io(job, frames)
    return job, captured


@pytest.mark.parametrize("psi, expected", [(0.02, DQ_PASS), (0.1, DQ_WARN), (0.3, DQ_FAIL),
                                           (float("nan"), DQ_WARN), (None, DQ_WARN)])
def test_psi_status(psi, expected):
    assert mdm.psi_status(psi) == expected


def test_sample_values_caps_size(spark):
    df = spark.createDataFrame([(float(i),) for i in range(1000)] + [(None,)], "v DOUBLE")
    assert len(mdm.sample_values(df, "v", 5000)) == 1000
    sampled = mdm.sample_values(df, "v", 100)
    assert 50 <= len(sampled) <= 200 and sampled == mdm.sample_values(df, "v", 100)


def test_drift_job_end_to_end(spark, job_config, frames, alerts):
    job, captured = make_job(spark, job_config, frames)
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    rows = dict((r["rule_id"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]))

    score = rows["model_drift.churn_gbt.score_psi"]
    assert score["status"] == "FAIL" and score["severity"] == "CRITICAL" and score["observed_value"] > 0.25
    assert score["details"]["current_rows"] == "200"            # challenger rows excluded
    assert rows["model_drift.churn_gbt.band_mix"]["status"] in ("WARN", "FAIL")
    volume = rows["model_drift.churn_gbt.volume"]
    assert volume["observed_value"] == -20.0 and volume["status"] == "WARN"
    assert rows["model_drift.propensity_category.score_psi"]["details"]["reason"].startswith("no scores")

    recency = rows["feature_drift.recency_days"]
    assert recency["status"] == "PASS" and recency["details"]["models"] == "churn_gbt,propensity_category"
    frequency = rows["feature_drift.frequency_365d"]
    assert frequency["status"] == "WARN" and "NULL rate" in frequency["details"]["note"]
    assert rows["feature_drift.web_sessions_30d"]["details"]["reason"] == "snapshot missing"
    assert "feature_drift.customer_sk" not in rows and "feature_drift.pref_channel_web" not in rows
    assert all(r["rule_type"] == "MODEL_DRIFT" and r["check_dt"] == TODAY for r in rows.values())
    assert result.metrics["psi.churn_gbt"] > 0.25
    assert alerts.notifications[0]["severity"] == "CRITICAL"


def test_configured_drift_severity_and_thresholds(spark, job_config, frames, alerts):
    specs = [StubSpec("churn_gbt", "churn", "4.2.0", [], {"drift_severity": "WARN"})]
    job, captured = make_job(spark, job_config, frames, params={"psi_fail": "50", "psi_warn": "40",
                                                                 "check_features": "false"}, specs=specs)
    assert job.run().status == STATUS_SUCCESS
    score = [r for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]) if r["rule_id"].endswith("score_psi")]
    assert score[0]["status"] == "PASS"


def test_forecast_drift(spark, job_config, frames, alerts):
    forecast = [{"sku_id": "SKU%07d" % i, "store_id": "S0101", "horizon_week": 1, "forecast_units": float(i % 20),
                 "forecast_run_dt": dt} for i in range(120) for dt in (TODAY, BASELINE)]
    frames[Tables.MART_DEMAND_FORECAST] = table_df(spark, Tables.MART_DEMAND_FORECAST, forecast)
    job, captured = make_job(spark, job_config, frames, params={"families": "churn", "check_features": "false"})
    assert job.run().status == STATUS_SUCCESS
    rows = dict((r["rule_id"], r) for r in rows_as_dicts(captured[Tables.AUDIT_DQ_CHECK_RESULTS]))
    forecast_row = rows["model_drift.demand_forecast.units_psi"]
    assert forecast_row["status"] == "PASS" and forecast_row["observed_value"] < 0.01


def test_no_models_skips(spark, job_config, frames):
    job, _ = make_job(spark, job_config, frames, specs=[])
    assert job.run().status == STATUS_SKIPPED


def test_job_identity():
    assert ModelDriftMonitorJob.job_name == "dq_model_drift"
    assert Tables.MART_CUSTOMER_MODEL_SCORES in ModelDriftMonitorJob.input_tables
    assert math.isclose(mdm.PSI_FAIL, 0.25)
