"""Tests for store_analytics.scoring.score_publisher.ScorePublishJob (JDBC + HDFS faked)."""
import json

import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import score_publisher
from store_analytics.scoring.score_publisher import ScorePublishJob

STATE = "/data/synthmart/control/watermarks/publish_scores.json"


def score_rows(score_dt="2024-01-15"):
    rows = []

    def add(sk, family, version, score, band, details, drivers, champion=True):
        rows.append({"customer_sk": sk, "loyalty_id": "L%09d" % sk, "model_name": family, "model_version": version,
                     "score": score, "score_band": band, "score_details": details,
                     "top_drivers": [{"feature": f, "contribution": c} for f, c in drivers],
                     "is_champion": champion, "score_dt": score_dt, "model_family": family})

    for sk, score, band in ((1, 0.12, "LOW"), (2, 0.48, "MEDIUM"), (3, 0.83, "CRITICAL"), (4, 0.66, "HIGH")):
        add(sk, "churn", "4.2.0", score, band, {"margin": 0.1},
            [("recency_days", 0.9), ("frequency_90d", -0.4), ("days_since_last_web_visit", 0.3),
             ("points_balance", 0.05)])
        add(sk, "churn", "5.0.0-rc1", score + 0.01, band, {"margin": 0.2}, [], champion=False)
    for sk, dept in ((1, "TOYS"), (2, "BEAUTY"), (3, "PHARMACY")):
        add(sk, "propensity", "2.3.1", 0.31, "HIGH", {"top_lift": 3.875, dept: 0.31}, [(dept, 3.875), ("HOME", 1.2)])
        add(sk, "propensity_legacy", "1.0.7", 0.7, "HIGH", {"GROCERY": 0.7}, [("GROCERY", 0.7)])
    return rows


@pytest.fixture
def jdbc_calls(monkeypatch):
    calls = []

    def fake_write(df, source_name, table, config, mode="append", batch_size=None, truncate=False):
        calls.append({"rows": [r.asDict() for r in df.collect()], "source": source_name, "table": table,
                      "mode": mode, "truncate": truncate, "columns": df.columns})
        return {"num_partitions": 8}

    monkeypatch.setattr(score_publisher.jdbc_utils, "write_jdbc_table", fake_write)
    return calls


def make_job(spark, job_config, rows=None, params=None, dry_run=False):
    from sa_testkit.builders import v_customer_current_df
    from sa_testkit.spark_helpers import stub_job_io, table_df
    job = ScorePublishJob(spark, job_config, "2024-01-15", params=params, dry_run=dry_run)
    stub_job_io(job, {Tables.MART_CUSTOMER_MODEL_SCORES: table_df(spark, Tables.MART_CUSTOMER_MODEL_SCORES,
                                                                  score_rows() if rows is None else rows),
                      Tables.V_CUSTOMER_CURRENT: v_customer_current_df(spark)})
    return job


def test_publishes_one_row_per_champion_customer(spark, job_config, fake_hdfs, jdbc_calls):
    result = make_job(spark, job_config).run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    call = jdbc_calls[0]
    assert (call["source"], call["table"], call["mode"], call["truncate"]) == \
        ("reporting", "crm.customer_scores", "overwrite", True)
    assert call["columns"] == list(score_publisher.PUBLISH_COLUMNS)
    rows = dict((r["customer_ref"], r) for r in call["rows"])
    assert len(rows) == 4
    first = rows["CRM40021000"]
    assert first["loyalty_id"] == "L000000001" and first["churn_model_version"] == "4.2.0"
    assert first["churn_score"] == pytest.approx(0.12)
    # only risk-raising drivers become reasons, frequency_90d (negative) is skipped
    assert [first["churn_reason_1"], first["churn_reason_2"], first["churn_reason_3"]] == \
        ["No recent purchase", "Not visiting the website/app", "Low points engagement"]
    assert first["propensity_top_department"] == "TOYS" and first["propensity_top_lift"] == pytest.approx(3.875)
    assert first["legacy_top_department"] == "GROCERY"
    assert rows["CRM40021003"]["propensity_top_department"] is None
    assert str(first["score_dt"]) == "2024-01-15"
    assert result.metrics["rows_published"] == 4 and result.metrics["churn_band.CRITICAL"] == 1
    state = json.loads(fake_hdfs.read_file(STATE))
    assert state["rows"] == 4 and state["score_dt"] == "2024-01-15"


def test_same_day_is_not_published_twice(spark, job_config, fake_hdfs, jdbc_calls):
    fake_hdfs.write_file(STATE, json.dumps({"score_dt": "2024-01-15", "rows": 4, "run_id": "r1"}))
    assert make_job(spark, job_config).run().status == STATUS_SKIPPED
    assert not jdbc_calls
    assert make_job(spark, job_config, params={"force": "true"}).run().status == STATUS_SUCCESS
    assert len(jdbc_calls) == 1


def test_volume_drop_guard(spark, job_config, fake_hdfs, jdbc_calls):
    fake_hdfs.write_file(STATE, json.dumps({"score_dt": "2024-01-14", "rows": 10}))
    result = make_job(spark, job_config).run()
    assert result.status == STATUS_FAILED and "dropped 60.0%" in result.error
    assert not jdbc_calls
    forced = make_job(spark, job_config, params={"force": "true"}).run()
    assert forced.status == STATUS_SUCCESS and forced.metrics["volume_change_pct"] == -60.0


def test_dry_run_and_missing_churn_scores(spark, job_config, fake_hdfs, jdbc_calls):
    result = make_job(spark, job_config, dry_run=True).run()
    assert result.status == STATUS_SUCCESS and not jdbc_calls
    assert not fake_hdfs.exists(STATE)
    rows = [r for r in score_rows() if r["model_family"] != "churn"]
    failed = make_job(spark, job_config, rows=rows).run()
    assert failed.status == STATUS_FAILED and "no champion churn scores" in failed.error


def test_reason_text():
    assert score_publisher.reason_text("recency_days") == "No recent purchase"
    assert score_publisher.reason_text("tier_changes_365d") == "Tier changes 365d"
    assert score_publisher.reason_text(None) is None
