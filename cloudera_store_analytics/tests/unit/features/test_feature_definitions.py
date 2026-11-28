"""Tests for store_analytics.features.feature_definitions (pure Python + schema_registry)."""
import pytest

from store_analytics.common.business_rules import rfm_segment
from store_analytics.common.constants import DEPARTMENTS
from store_analytics.common.schema_registry import column_names
from store_analytics.common.table_registry import Tables
from store_analytics.features import feature_definitions as fd


def test_catalogue_is_consistent_with_schema_registry():
    assert fd.validate_catalogue() == []


@pytest.mark.parametrize("table, group", [
    (Tables.FEAT_CUSTOMER_RFM_DAILY, fd.GROUP_CUSTOMER_RFM),
    (Tables.FEAT_CUSTOMER_BEHAVIOR, fd.GROUP_CUSTOMER_BEHAVIOR),
    (Tables.FEAT_CUSTOMER_LTV_HISTORY, fd.GROUP_CUSTOMER_LTV),
    (Tables.FEAT_PRODUCT_DEMAND, fd.GROUP_PRODUCT_DEMAND),
    (Tables.FEAT_STORE_PERFORMANCE, fd.GROUP_STORE_PERFORMANCE),
])
def test_job_written_groups_cover_every_feature_column(table, group):
    documented = set(fd.feature_names(group))
    columns = set(column_names(table)) - {"load_ts"}
    assert documented == columns


def test_get_feature_specs_aliases_and_unknown_group():
    customer = fd.get_feature_specs("customer")
    names = [s.name for s in customer]
    assert names.count("customer_sk") == 1          # de-duplicated across rfm/behavior/ltv
    assert "web_sessions_30d" in names and "ltv_decile" in names
    assert fd.get_feature_specs("BEHAVIOUR") == list(fd.CUSTOMER_BEHAVIOR_FEATURES)
    with pytest.raises(KeyError):
        fd.get_feature_specs("weather")


def test_customer_features_constant_contains_all_customer_groups():
    assert len(fd.CUSTOMER_FEATURES) == (len(fd.CUSTOMER_RFM_FEATURES) + len(fd.CUSTOMER_BEHAVIOR_FEATURES)
                                         + len(fd.CUSTOMER_LTV_FEATURES))


def test_model_feature_sets():
    assert len(fd.MODEL_FEATURE_SETS["churn_gbt"]) == 26
    assert fd.model_feature_set("churn_gbt")[-2:] == ["pref_channel_WEB", "pref_channel_APP"]
    assert len(fd.model_feature_set("propensity_category")) == 21
    assert "share_GROCERY" in fd.model_feature_set("propensity_category")
    with pytest.raises(KeyError):
        fd.model_feature_set("weather_model")


def test_base_columns_resolve_derived_inputs():
    churn = fd.base_columns_for_model("churn_gbt")
    assert "preferred_channel" in churn
    assert "pref_channel_WEB" not in churn
    assert churn.count("preferred_channel") == 1
    propensity = fd.base_columns_for_model("propensity_category")
    assert "category_share" in propensity
    assert not [c for c in propensity if c.startswith("share_")]


def test_derived_expressions():
    assert fd.derived_feature_expression("pref_channel_WEB") == "CAST(preferred_channel = 'WEB' AS INT)"
    grocery = fd.derived_feature_expression("share_GROCERY")
    assert "substr(k, 2, 1) = '1'" in grocery
    assert fd.department_share_expression("D80") == fd.derived_feature_expression("share_PHARMACY")
    assert len([k for k in fd.DERIVED_FEATURES if k.startswith("share_")]) == len(DEPARTMENTS)
    with pytest.raises(KeyError):
        fd.derived_feature_expression("recency_days")
    with pytest.raises(KeyError):
        fd.department_share_expression("D99")


def test_department_share_expression_runs_on_spark(spark):
    df = spark.sql("SELECT map('C1010', 0.25D, 'C1050', 0.25D, 'C4010', 0.5D) AS category_share")
    row = df.selectExpr("%s AS grocery" % fd.department_share_expression("D10"),
                        "%s AS electronics" % fd.department_share_expression("D40"),
                        "%s AS toys" % fd.department_share_expression("D60")).collect()[0]
    assert row["grocery"] == pytest.approx(0.5)
    assert row["electronics"] == pytest.approx(0.5)
    assert row["toys"] == 0.0


def test_rfm_segment_allowed_values_cover_business_rule_outputs():
    spec = fd.get_feature_spec("rfm_segment")
    produced = set(rfm_segment(r, f, m) for r in range(1, 6) for f in range(1, 6) for m in range(1, 6))
    assert produced <= set(spec.allowed_values)


def test_defaults_and_lookup():
    defaults = fd.default_values("rfm")
    assert defaults["frequency_90d"] == 0
    assert "recency_days" not in defaults
    assert fd.get_feature_spec("units_lag_52w").table == Tables.FEAT_PRODUCT_DEMAND
    with pytest.raises(KeyError):
        fd.get_feature_spec("units_lag_52w", group="customer")
    assert all(s.table == Tables.FEAT_STORE_PERFORMANCE for s in fd.specs_for_table(Tables.FEAT_STORE_PERFORMANCE))


def test_catalogue_rows_list_model_usage():
    rows = dict(((r["table"], r["feature"]), r) for r in fd.catalogue_rows())
    recency = rows[(Tables.FEAT_CUSTOMER_RFM_DAILY, "recency_days")]
    assert "churn_gbt" in recency["models"]
    assert rows[(Tables.FEAT_CUSTOMER_RFM_DAILY, "rfm_segment")]["allowed"].startswith("CHAMPIONS")


def test_validate_catalogue_reports_problems():
    def lookup(table):
        return [("customer_sk", "bigint")]
    problems = fd.validate_catalogue(column_lookup=lookup)
    assert any("recency_days is not a column" in p for p in problems)
