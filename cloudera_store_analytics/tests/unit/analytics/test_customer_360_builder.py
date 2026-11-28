"""Tests for store_analytics.analytics.customer_360_builder."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import customer_360_builder as c360
from store_analytics.common.business_rules import churn_risk_band
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SUCCESS
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

D = datetime.date
TS = datetime.datetime
RUN_DATE = D(2024, 1, 15)

FEATURES_DDL = ("customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_365d INT, "
                "monetary_365d DECIMAL(18,2), r_score INT, f_score INT, m_score INT, rfm_segment STRING, "
                "tenure_days INT, preferred_channel STRING, top_category_cd STRING, promo_purchase_ratio DECIMAL(7,4), "
                "return_rate_365d DECIMAL(7,4), web_sessions_30d INT, cart_abandon_rate_30d DECIMAL(7,4), "
                "web_conversion_rate_90d DECIMAL(7,4), points_balance BIGINT, predicted_ltv_36m DECIMAL(18,2), "
                "ltv_decile INT, snapshot_dt STRING")


def customer(sk, loyalty_id, opt_in=True, region="R01", store="S0101", tier="GOLD", deleted=False,
             enrollment=D(2018, 5, 1), channels=("EMAIL", "APP")):
    return {"customer_sk": sk, "customer_ref": "CRM4%07d" % sk, "loyalty_id": loyalty_id, "age_band": "35-44",
            "gender_cd": "F",
            "address": {"line1": "1 Sample Street", "city": "Port Alder", "region_cd": region, "postal_cd": "10010",
                        "country_cd": "US"} if region else None,
            "enrollment_date": enrollment, "loyalty_tier": tier, "marketing_opt_in": opt_in,
            "preferred_store_id": store, "contact_channels": list(channels), "is_current": True,
            "is_deleted": deleted}


def feature(sk, loyalty_id, segment, ltv_decile=5, tenure=900, points=1000, top_category="C1010", cart=0.0,
            sessions=0, channel="STORE", snapshot="2024-01-15"):
    return (sk, loyalty_id, 10, 12, Decimal("640.00"), 4, 4, 4, segment, tenure, channel, top_category,
            Decimal("0.2500"), Decimal("0.0400"), sessions, Decimal(str(cart)), Decimal("0.1000"), points,
            Decimal("1800.00"), ltv_decile, snapshot)


def score(sk, family, value, score_dt="2024-01-15", band=None, details=None, champion=True,
          scored_ts=TS(2024, 1, 15, 5, 0, 0)):
    return {"customer_sk": sk, "loyalty_id": "L%09d" % sk, "model_name": family + "_model", "model_version": "1.0",
            "score": value, "score_band": band, "score_details": details, "is_champion": champion,
            "scored_ts": scored_ts, "score_dt": score_dt, "model_family": family}


@pytest.fixture
def inputs(spark):
    customers = [
        customer(1, "L000000001"),
        customer(2, "L000000002"),
        customer(3, "L000000003", opt_in=False),
        customer(4, "L000000004"),
        customer(5, "L000000005", region=None, store="S0104", tier="BASIC", enrollment=D(2024, 1, 1)),
        customer(6, "L000000006", deleted=True),
        customer(7, "L000000007", tier="SILVER", channels=("EMAIL",)),
    ]
    features = [
        feature(1, "L000000001", "CHAMPIONS", ltv_decile=9),
        feature(2, "L000000002", "LOYAL", ltv_decile=9),
        feature(3, "L000000003", "HIBERNATING"),
        feature(4, "L000000004", "LOST"),
        feature(6, "L000000006", "CHAMPIONS"),
        feature(7, "L000000007", "POTENTIAL_LOYALIST", points=6000, top_category="C2010"),
    ]
    scores = [
        score(1, "churn", 0.2), score(1, "churn", 0.9, score_dt="2024-01-14"),
        score(2, "churn", 0.7, band="HIGH"), score(3, "churn", 0.5), score(4, "churn", 0.4), score(7, "churn", 0.1),
        score(7, "churn", 0.99, champion=False, scored_ts=TS(2024, 1, 15, 6, 0, 0)),
        score(1, "propensity", 0.7, details={"HOME": 0.7, "GROCERY": 0.2}),
        score(1, "propensity_legacy", 0.9, details={"TOYS": 0.9}),
        score(7, "propensity_legacy", 0.3, details={"GROCERY": 0.3, "BEAUTY": 0.1}),
    ]
    stores = [{"store_sk": 1, "store_id": "S0101", "region_cd": "R01"},
              {"store_sk": 4, "store_id": "S0104", "region_cd": "R02"}]
    return {
        Tables.V_CUSTOMER_CURRENT: table_df(spark, Tables.V_CUSTOMER_CURRENT, customers),
        Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, features, FEATURES_DDL),
        Tables.MART_CUSTOMER_MODEL_SCORES: table_df(spark, Tables.MART_CUSTOMER_MODEL_SCORES, scores),
        Tables.DIM_STORE: table_df(spark, Tables.DIM_STORE, stores),
        Tables.MART_CUSTOMER_360: table_df(spark, Tables.MART_CUSTOMER_360, []),
    }


@pytest.fixture
def contact_history(tmp_path):
    path = tmp_path / "crm_contact_history.csv"
    path.write_text("loyalty_id|campaign_id|contact_ts|channel|contact_type\n"
                    "L000000004|CMP0001|2024-01-12 09:30:00|EMAIL|MARKETING\n"
                    "L000000001|CMP0000|2024-01-01 09:30:00|EMAIL|MARKETING\n"
                    "L000000002|SRV0042|2024-01-14 10:00:00|SMS|SERVICE\n")
    return str(path)


def run_job(spark, job_config, inputs, contact_path=None, **params):
    config = job_config
    if contact_path:
        config = job_config.with_overrides({"customer_360": {"contact_history_path": contact_path}})
    else:
        params.setdefault("use_contact_history", "false")
    job = c360.Customer360BuildJob(spark, config, RUN_DATE, params=params)
    captured = stub_job_io(job, inputs, validate_writes=True)
    job.exports = {}
    job.write_export = lambda df, name: job.exports.__setitem__(name, rows_as_dicts(df))
    return job, job.run(raise_on_failure=True), captured


def test_churn_band_expr_matches_business_rules(spark):
    values = [None, 0.0, 0.2, 0.35, 0.59, 0.6, 0.8, 0.95]
    df = create_df(spark, [(v,) for v in values], "churn_score DOUBLE")
    got = [r["band"] for r in df.select(c360.churn_band_expr().alias("band")).collect()]
    assert got == [churn_risk_band(v) for v in values]


def test_latest_scores_prefers_newest_champion_and_current_propensity(spark, inputs):
    out = dict((r["customer_sk"], r) for r in rows_as_dicts(
        c360.latest_scores(inputs[Tables.MART_CUSTOMER_MODEL_SCORES], RUN_DATE)))
    assert out[1]["churn_score"] == pytest.approx(0.2) and out[1]["churn_risk_band"] == "LOW"
    assert out[2]["churn_risk_band"] == "HIGH"
    assert out[7]["churn_score"] == pytest.approx(0.1)                     # challenger row ignored
    assert (out[1]["propensity_top_category"], out[1]["propensity_family"]) == ("HOME", "propensity")
    assert out[1]["propensity_top_score"] == pytest.approx(0.7)
    assert (out[7]["propensity_top_category"], out[7]["propensity_family"]) == ("GROCERY", "propensity_legacy")


def test_latest_scores_falls_back_to_previous_day(spark, inputs):
    scores = inputs[Tables.MART_CUSTOMER_MODEL_SCORES]
    out = dict((r["customer_sk"], r) for r in rows_as_dicts(
        c360.latest_scores(scores.where("score_dt = '2024-01-14'"), RUN_DATE, lookback_days=3)))
    assert out[1]["churn_score"] == pytest.approx(0.9)
    assert out[1]["churn_score_dt"] == "2024-01-14"
    assert c360.latest_scores(scores.where("score_dt = '2024-01-14'"), RUN_DATE, lookback_days=1).count() == 0


def test_nba_rules_first_match_wins(spark):
    ddl = ("marketing_opt_in BOOLEAN, recently_contacted BOOLEAN, customer_segment STRING, churn_risk_band STRING, "
           "ltv_decile INT, cart_abandon_rate_30d DOUBLE, web_sessions_30d INT, loyalty_tier STRING, "
           "points_balance BIGINT, propensity_top_score DOUBLE, propensity_top_category STRING, "
           "top_category_cd STRING, has_app BOOLEAN, preferred_channel STRING")
    rows = [
        (False, True, "VIP_AT_RISK", "HIGH", 9, 0.9, 5, "BASIC", 9000, 0.9, "HOME", "C1010", False, "WEB"),
        (True, True, "VIP_AT_RISK", "HIGH", 9, 0.0, 0, "GOLD", 0, None, None, None, True, "STORE"),
        (True, False, "MASS", "CRITICAL", 6, 0.0, 0, "GOLD", 0, None, None, None, True, "STORE"),
        (True, False, "MASS", "CRITICAL", 2, 0.7, 4, "GOLD", 0, None, None, None, True, "STORE"),
        (True, False, "GROWTH", "LOW", 5, 0.1, 1, "BASIC", 5000, 0.4, "HOME", "C1010", True, "STORE"),
        (True, False, "GROWTH", "LOW", 5, 0.1, 1, "GOLD", 100, 0.55, "beauty", "C1010", True, "STORE"),
        (True, False, "MASS", "LOW", 5, 0.1, 1, "GOLD", 100, 0.2, "HOME", "C1010", False, "WEB"),
        (True, False, "MASS", None, None, None, None, "GOLD", None, None, None, None, True, "STORE"),
    ]
    out = c360.next_best_action(create_df(spark, rows, ddl)).select("next_best_action", "nba_rule_id").collect()
    assert [r["next_best_action"] for r in out] == [
        "NO_CONTACT", "RECENTLY_CONTACTED", "RETENTION_OFFER", "CART_RECOVERY", "TIER_UPGRADE_NUDGE",
        "CROSS_SELL_BEAUTY", "APP_ADOPTION", "NONE"]
    assert [r["nba_rule_id"] for r in out][:3] == ["NBA01", "NBA02", "NBA04"]
    assert out[-1]["nba_rule_id"] == "DEFAULT"


def test_job_builds_snapshot_with_segments_and_actions(spark, job_config, inputs, contact_history):
    job, result, captured = run_job(spark, job_config, inputs, contact_path=contact_history,
                                    min_score_coverage_pct="50")
    assert result.status == STATUS_SUCCESS, result.error
    assert "customers_moved" not in result.metrics                       # no previous snapshot
    nba = dict(((r["region_cd"], r["customer_segment"], r["next_best_action"]), r) for r in job.exports["nba_summary"])
    assert nba[("R01", "VIP", "CROSS_SELL_HOME")]["customers"] == 1
    assert nba[("R02", "NEW", "WELCOME_SERIES")]["nba_rule_id"] == "NBA07"
    rows = dict((r["customer_sk"], r) for r in rows_as_dicts(captured[Tables.MART_CUSTOMER_360]))
    assert sorted(rows) == [1, 2, 3, 4, 5, 7]                             # soft-deleted customer dropped
    expected = {
        1: ("VIP", "CROSS_SELL_HOME"),
        2: ("VIP_AT_RISK", "RETENTION_CALL"),                             # service contact does not suppress
        3: ("LAPSED", "NO_CONTACT"),
        4: ("LAPSED", "RECENTLY_CONTACTED"),
        5: ("NEW", "WELCOME_SERIES"),
        7: ("GROWTH", "TIER_UPGRADE_NUDGE"),
    }
    assert dict((sk, (r["customer_segment"], r["next_best_action"])) for sk, r in rows.items()) == expected
    new = rows[5]
    assert new["region_cd"] == "R02" and new["tenure_days"] == 14 and new["rfm_segment"] == "NEW"
    assert new["churn_score"] is None and new["churn_risk_band"] is None
    assert rows[1]["snapshot_dt"] == "2024-01-15"
    assert rows[1]["monetary_365d"] == Decimal("640.00")
    assert rows[7]["propensity_top_category"] == "GROCERY"
    assert result.metrics["customers"] == 6
    assert result.metrics["churn_coverage_pct"] == pytest.approx(83.33)
    assert result.metrics["propensity_legacy_fallback"] == 1
    assert result.metrics["recently_contacted"] == 1 and result.metrics["no_contact"] == 1
    assert result.metrics["profile_unknown_region"] == 0 and result.metrics["profile_unknown_tier"] == 0


def test_low_score_coverage_marks_partial(spark, job_config, inputs):
    _, result, captured = run_job(spark, job_config, inputs)
    assert result.status == STATUS_PARTIAL
    assert "coverage" in result.metrics["partial_reason"]
    assert result.metrics.get("contact_history_missing") is None
    assert Tables.MART_CUSTOMER_360 in captured


def test_missing_contact_history_does_not_fail(spark, job_config, inputs, tmp_path):
    _, result, captured = run_job(spark, job_config, inputs, contact_path=str(tmp_path / "missing"),
                                  min_score_coverage_pct="50")
    assert result.status == STATUS_SUCCESS
    assert result.metrics["contact_history_missing"] == 1
    actions = dict((r["customer_sk"], r["next_best_action"]) for r in rows_as_dicts(captured[Tables.MART_CUSTOMER_360]))
    assert actions[4] == "WINBACK_COUPON"


def test_stale_features_fail_the_job(spark, job_config, inputs):
    inputs[Tables.V_CUSTOMER_FEATURES_LATEST] = create_df(
        spark, [feature(1, "L000000001", "CHAMPIONS", snapshot="2024-01-05")], FEATURES_DDL)
    job = c360.Customer360BuildJob(spark, job_config, RUN_DATE, params={"use_contact_history": "false"})
    captured = stub_job_io(job, inputs)
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)
    assert Tables.MART_CUSTOMER_360 not in captured


def test_duplicate_customers_fail_the_job(spark, job_config, inputs):
    features = inputs[Tables.V_CUSTOMER_FEATURES_LATEST]
    inputs[Tables.V_CUSTOMER_FEATURES_LATEST] = features.unionByName(features.where("customer_sk = 2"))
    job = c360.Customer360BuildJob(spark, job_config, RUN_DATE, params={"use_contact_history": "false"})
    stub_job_io(job, inputs)
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)


def test_segment_migration_against_previous_snapshot(spark, job_config, inputs):
    previous = [{"customer_sk": sk, "customer_segment": segment, "next_best_action": action,
                 "snapshot_dt": "2024-01-14"} for sk, segment, action in [
        (1, "VIP", "CROSS_SELL_HOME"), (2, "VIP", "CROSS_SELL_HOME"), (3, "LAPSED", "NO_CONTACT"),
        (4, "AT_RISK", "NONE"), (7, "GROWTH", "TIER_UPGRADE_NUDGE"), (9, "MASS", "NONE")]]
    previous.append({"customer_sk": 1, "customer_segment": "MASS", "next_best_action": "NONE",
                     "snapshot_dt": "2024-01-13"})
    inputs[Tables.MART_CUSTOMER_360] = table_df(spark, Tables.MART_CUSTOMER_360, previous)
    _, result, _ = run_job(spark, job_config, inputs, min_score_coverage_pct="50")
    assert result.metrics["customers_stayed"] == 3
    assert result.metrics["customers_moved"] == 2                       # 2 -> VIP_AT_RISK, 4 -> LAPSED
    assert result.metrics["customers_entered"] == 1 and result.metrics["customers_left"] == 1
    assert result.metrics["segment_moved_pct"] == pytest.approx(40.0)
    assert result.status == STATUS_PARTIAL
    assert "changed segment" in result.metrics["partial_reason"]


def test_migration_summary():
    rows = [{"from_segment": "VIP", "to_segment": "VIP", "customers": 8, "action_changed": 1},
            {"from_segment": "VIP", "to_segment": "VIP_AT_RISK", "customers": 2, "action_changed": 2},
            {"from_segment": "(ENTERED)", "to_segment": "NEW", "customers": 5, "action_changed": 0},
            {"from_segment": "LAPSED", "to_segment": "(LEFT)", "customers": 1, "action_changed": 0}]
    summary = c360.migration_summary(rows)
    assert summary["segment_moved_pct"] == pytest.approx(20.0)
    assert summary["action_changed_pct"] == pytest.approx(30.0)
    assert (summary["customers_entered"], summary["customers_left"]) == (5, 1)
