"""Tests for store_analytics.scoring.champion_challenger (metrics + ChampionChallengerJob)."""
import itertools
import json
import random

import pytest

from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import champion_challenger as cc
from store_analytics.scoring.champion_challenger import ChampionChallengerJob, auc_score

BANDS = {"LOW": 0.0, "MEDIUM": 0.35, "HIGH": 0.6, "CRITICAL": 0.8}


def brute_force_auc(labels, scores):
    pos = [s for y, s in zip(labels, scores) if y]
    neg = [s for y, s in zip(labels, scores) if not y]
    wins = sum(1.0 if p > n else 0.5 if p == n else 0.0 for p, n in itertools.product(pos, neg))
    return wins / (len(pos) * len(neg))


# ---------------------------------------------------------------------------------------------
# metrics
# ---------------------------------------------------------------------------------------------
def test_auc_matches_pairwise_definition_with_ties():
    rng = random.Random(11)
    labels = [rng.random() < 0.3 for _ in range(300)]
    scores = [round(rng.random(), 1) for _ in range(300)]            # many ties
    assert auc_score(labels, scores) == pytest.approx(brute_force_auc(labels, scores), abs=1e-12)
    assert auc_score([1, 0], [0.9, 0.1]) == 1.0
    assert auc_score([1, 0], [0.1, 0.9]) == 0.0
    assert auc_score([1, 0, 1, 0], [0.5, 0.5, 0.5, 0.5]) == 0.5


def test_auc_ignores_missing_and_needs_both_classes():
    assert auc_score([1, 0, None, 1], [0.8, 0.2, 0.9, float("nan")]) == 1.0
    with pytest.raises(ValueError):
        auc_score([1, 1, 1], [0.1, 0.2, 0.3])


def test_calibration_and_ranking_metrics():
    labels = [1, 0, 1, 0, 0, 0, 0, 0, 0, 1]
    probs = [0.9, 0.1, 0.8, 0.2, 0.1, 0.3, 0.2, 0.1, 0.4, 0.7]
    assert cc.brier_score(labels, probs) == pytest.approx(sum((p - y) ** 2 for y, p in zip(labels, probs)) / 10)
    assert 0.0 <= cc.expected_calibration_error(labels, probs, bins=5) < 0.3
    assert cc.ks_statistic(labels, probs) == pytest.approx(1.0)
    assert cc.top_decile_lift(labels, probs) == pytest.approx(1 / 0.3)
    assert cc.brier_score([], []) is None and cc.ks_statistic([1], [0.2]) is None
    shares = cc.band_shares([0.1, 0.4, 0.7, 0.9], BANDS)
    assert list(shares.values()) == [25.0, 25.0, 25.0, 25.0]


def paired_rows(n=600, dates=("2023-10-08", "2023-10-15"), champion_noise=0.25, seed=3):
    """Calibrated challenger (labels drawn from its score), noisier champion."""
    rng = random.Random(seed)
    rows = []
    for score_dt in dates:
        for _ in range(n):
            s_chall = min(0.99, max(0.01, rng.betavariate(1.2, 5.0)))
            label = 1 if rng.random() < s_chall else 0
            s_champ = min(0.99, max(0.01, s_chall + rng.gauss(0, champion_noise)))
            rows.append({"score_dt": score_dt, "label": label, "s_champ": s_champ, "s_chall": s_chall})
    return rows


def test_evaluate_pairs_promotes_a_clearly_better_challenger():
    report = cc.evaluate_pairs(paired_rows(), BANDS, min_gain=0.01)
    assert [d["score_dt"] for d in report["score_dates"]] == ["2023-10-08", "2023-10-15"]
    assert report["mean_auc_gain"] > 0.02
    low, high = report["gain_ci_95"]
    assert 0 < low <= high
    assert report["decision"] == cc.DECISION_PROMOTE and report["reasons"] == []


def test_evaluate_pairs_keeps_champion_below_threshold_or_over_budget():
    report = cc.evaluate_pairs(paired_rows(champion_noise=0.01), BANDS, min_gain=0.5)
    assert report["decision"] == cc.DECISION_KEEP
    assert "below" in report["reasons"][0]
    report = cc.evaluate_pairs(paired_rows(), BANDS, min_gain=0.0, max_high_risk_pct=1.0)
    assert any("budget" in reason for reason in report["reasons"])
    assert cc.evaluate_pairs(paired_rows(n=50), BANDS, 0.01)["decision"] == cc.DECISION_INSUFFICIENT


# ---------------------------------------------------------------------------------------------
# job
# ---------------------------------------------------------------------------------------------
def score_and_label_frames(spark, rows):
    from sa_testkit.spark_helpers import table_df
    scores, labels = [], {}
    for index, row in enumerate(rows):
        sk = 1000 + index % 600
        for version, key in (("4.2.0", "s_champ"), ("5.0.0-rc1", "s_chall")):
            scores.append({"customer_sk": sk, "loyalty_id": "L%09d" % sk, "model_name": "churn_gbt",
                           "model_version": version, "score": row[key], "score_band": None,
                           "is_champion": version == "4.2.0", "score_dt": row["score_dt"], "model_family": "churn"})
        labels[sk] = row["label"]
    ltv = [{"customer_sk": sk, "loyalty_id": "L%09d" % sk, "churn_flag_next_90d": bool(label),
            "snapshot_month": "2023-10"} for sk, label in labels.items()]
    return (table_df(spark, Tables.MART_CUSTOMER_MODEL_SCORES, scores),
            table_df(spark, Tables.FEAT_CUSTOMER_LTV_HISTORY, ltv))


def make_job(spark, job_config, rows, params=None):
    from sa_testkit.spark_helpers import stub_job_io, table_df
    scores, ltv = score_and_label_frames(spark, rows)
    job = ChampionChallengerJob(spark, job_config, "2024-01-14", params=dict({"sample_modulus": "1"}, **(params or {})))
    captured = stub_job_io(job, {Tables.MART_CUSTOMER_MODEL_SCORES: scores, Tables.FEAT_CUSTOMER_LTV_HISTORY: ltv,
                                 Tables.FACT_SALES_TXN: table_df(spark, Tables.FACT_SALES_TXN, [])})
    return job, captured


def test_job_writes_evaluation_report(spark, job_config, fake_hdfs):
    rows = paired_rows(n=600, dates=("2023-10-15",), champion_noise=0.01)
    job, captured = make_job(spark, job_config, rows)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    path = "/data/synthmart/models/churn_gbt/evaluations/2024-01-14.json"
    assert result.metrics["evaluation_file"] == path
    report = json.loads(fake_hdfs.read_file(path))
    assert report["champion_version"] == "4.2.0" and report["challenger_version"] == "5.0.0-rc1"
    assert report["paired_rows"] == 600
    assert report["decision"] in (cc.DECISION_KEEP, cc.DECISION_PROMOTE)
    assert result.metrics["promotion_record_written"] is False          # auto_promote is off
    assert not captured                                                 # no Hive writes


def test_auto_promote_writes_promotion_record(spark, job_config, fake_hdfs):
    config = job_config.with_overrides({"models.churn_gbt.auto_promote": True})
    job, _ = make_job(spark, config, paired_rows(n=600, dates=("2023-10-15",)))
    result = job.run(raise_on_failure=True)
    assert result.metrics["decision"] == cc.DECISION_PROMOTE
    record = json.loads(fake_hdfs.read_file("/data/synthmart/models/churn_gbt/promotions/2024-01-14.json"))
    assert record["to_version"] == "5.0.0-rc1" and record["from_version"] == "4.2.0"


def test_no_matured_score_dates_is_insufficient(spark, job_config, fake_hdfs):
    job, _ = make_job(spark, job_config, paired_rows(n=10, dates=("2023-12-31",)))
    result = job.run(raise_on_failure=True)
    assert result.metrics["decision"] == cc.DECISION_INSUFFICIENT


def test_skip_without_challenger(spark, job_config):
    config = job_config.with_overrides({"models.churn_gbt.challenger_version": None})
    job = ChampionChallengerJob(spark, config, "2024-01-14")
    from sa_testkit.spark_helpers import stub_job_io
    stub_job_io(job, {})
    assert job.run().status == STATUS_SKIPPED
