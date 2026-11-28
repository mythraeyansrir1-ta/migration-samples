"""Tests for store_analytics.scoring.feature_assembler."""
import pytest

from store_analytics.common.exceptions import DataQualityError, PartitionNotFoundError
from store_analytics.common.table_registry import Tables
from store_analytics.scoring import feature_assembler as fa

VIEW_DDL = ("customer_sk BIGINT, loyalty_id STRING, recency_days INT, frequency_90d INT, frequency_365d INT, "
            "monetary_365d DECIMAL(18,2), preferred_channel STRING, category_share MAP<STRING,DOUBLE>, "
            "web_conversion_rate_90d DECIMAL(7,4), days_since_last_web_visit INT, snapshot_dt STRING")


def view_rows(snapshot="2024-01-15"):
    return [
        {"customer_sk": 1, "loyalty_id": "L000100200", "recency_days": 3, "frequency_90d": 9, "frequency_365d": 30,
         "monetary_365d": 1520.40, "preferred_channel": "STORE",
         "category_share": {"C1010": 0.4, "C1020": 0.2, "C4010": 0.3, "C6010": 0.1},
         "web_conversion_rate_90d": None, "days_since_last_web_visit": None, "snapshot_dt": snapshot},
        {"customer_sk": 2, "loyalty_id": "L000100217", "recency_days": 45, "frequency_90d": 2, "frequency_365d": 11,
         "monetary_365d": 410.00, "preferred_channel": "WEB", "category_share": {"C3010": 0.7, "C3030": 0.3},
         "web_conversion_rate_90d": 0.12, "days_since_last_web_visit": 4, "snapshot_dt": snapshot},
        {"customer_sk": 3, "loyalty_id": "L000100234", "recency_days": 200, "frequency_90d": 0, "frequency_365d": 2,
         "monetary_365d": 35.10, "preferred_channel": "APP", "category_share": {"C8010": 1.0},
         "web_conversion_rate_90d": 0.0, "days_since_last_web_visit": 150, "snapshot_dt": snapshot},
        {"customer_sk": 8, "loyalty_id": "L000100710", "recency_days": 12, "frequency_90d": 3, "frequency_365d": 7,
         "monetary_365d": 99.99, "preferred_channel": None, "category_share": None,
         "web_conversion_rate_90d": None, "days_since_last_web_visit": None, "snapshot_dt": snapshot},
    ]


def make_assembler(spark, job_config, frames, run_date="2024-01-15"):
    from sa_testkit.spark_helpers import filter_condition

    def read_table(name, partition_filter=None, columns=None):
        frame = frames[name]
        if partition_filter is not None:
            frame = frame.where(filter_condition(partition_filter))
        return frame.select(*columns) if columns else frame

    return fa.FeatureAssembler(spark, job_config, run_date, read_table=read_table)


@pytest.fixture
def frames(spark):
    from sa_testkit.spark_helpers import create_df
    customers = create_df(spark, [{"customer_sk": sk} for sk in (1, 2, 3)], "customer_sk BIGINT")
    return {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows(), VIEW_DDL),
            Tables.V_CUSTOMER_CURRENT: customers}


# ---------------------------------------------------------------------------------------------
# pure Python helpers
# ---------------------------------------------------------------------------------------------
def test_department_shares_roll_up_categories():
    shares = fa.department_shares({"C1010": 0.4, "C1020": 0.2, "C4010": 0.3, "C9999": 0.5, "C6010": None})
    assert shares["share_GROCERY"] == pytest.approx(0.6)
    assert shares["share_ELECTRONICS"] == pytest.approx(0.3)
    assert shares["share_TOYS"] == 0.0
    assert list(shares)[0] == "share_GROCERY" and len(shares) == 8


def test_derive_row_features_and_required_columns():
    row = fa.derive_row_features({"preferred_channel": "APP", "category_share": {"C8010": 1.0}})
    assert (row["pref_channel_APP"], row["pref_channel_WEB"], row["pref_channel_STORE"]) == (1, 0, 0)
    assert row["share_PHARMACY"] == 1.0
    assert fa.derive_row_features({})["pref_channel_WEB"] is None
    cols = fa.required_columns(["recency_days", "pref_channel_WEB", "pref_channel_APP", "share_TOYS"])
    assert cols == ["customer_sk", "loyalty_id", "snapshot_dt", "recency_days", "preferred_channel", "category_share"]
    assert fa.union_features([["a", "b"], ["b", "c"]]) == ["a", "b", "c"]
    assert fa.snapshot_age_days("2024-01-13", "2024-01-15") == 2


def test_derived_expressions_come_from_feature_catalogue():
    definitions = pytest.importorskip("store_analytics.features.feature_definitions")
    assert fa._derived_expression("share_TOYS") == definitions.derived_feature_expression("share_TOYS")
    assert "preferred_channel = 'STORE'" in fa._derived_expression("pref_channel_STORE")
    with pytest.raises(KeyError):
        fa._derived_expression("share_JEWELRY")


# ---------------------------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------------------------
def test_assemble_restricts_population_and_derives_inputs(spark, job_config, frames):
    assembler = make_assembler(spark, job_config, frames)
    features = ["recency_days", "frequency_90d", "monetary_365d", "pref_channel_WEB", "share_GROCERY",
                "share_APPAREL", "days_since_last_web_visit"]
    frame = assembler.assemble(features, population={"max_recency_days": 120}, customers=frames[Tables.V_CUSTOMER_CURRENT])
    assert frame.columns == ["customer_sk", "loyalty_id", "snapshot_dt"] + features
    assert all(dict(frame.dtypes)[f] == "double" for f in features)
    rows = dict((r["customer_sk"], r.asDict()) for r in frame.collect())
    assert sorted(rows) == [1, 2]                       # 3 inactive (200 days), 8 deleted
    assert rows[1]["share_GROCERY"] == pytest.approx(0.6)
    assert rows[1]["pref_channel_WEB"] == 0.0 and rows[2]["pref_channel_WEB"] == 1.0
    assert rows[2]["share_APPAREL"] == pytest.approx(1.0)
    assert rows[1]["days_since_last_web_visit"] is None  # missing stays missing for the trees
    assert assembler.stats["feature_snapshot_dt"] == "2024-01-15"
    assert assembler.stats["feature_rows"] == 4


def test_stale_snapshot_is_rejected(spark, job_config):
    from sa_testkit.spark_helpers import create_df
    frames = {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows("2024-01-10"), VIEW_DDL)}
    with pytest.raises(PartitionNotFoundError, match="5 days older"):
        make_assembler(spark, job_config, frames).assemble(["recency_days"])


def test_empty_view_and_missing_columns(spark, job_config):
    from sa_testkit.spark_helpers import create_df
    empty = {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, [], VIEW_DDL)}
    with pytest.raises(PartitionNotFoundError):
        make_assembler(spark, job_config, empty).assemble(["recency_days"])
    full = {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, view_rows(), VIEW_DDL)}
    with pytest.raises(DataQualityError, match="tier_changes_365d"):
        make_assembler(spark, job_config, full).assemble(["tier_changes_365d"])


def test_all_null_input_fails_null_check(spark, job_config, frames):
    assembler = make_assembler(spark, job_config, frames)
    with pytest.raises(DataQualityError, match="NULL for every customer"):
        assembler.assemble(["recency_days", "web_conversion_rate_90d"], population={"max_recency_days": 20},
                           customers=frames[Tables.V_CUSTOMER_CURRENT])
    frame = assembler.assemble(["recency_days", "web_conversion_rate_90d"], check_nulls=False)
    total, profile = assembler.null_profile(frame, ["recency_days", "web_conversion_rate_90d"])
    assert total == 4 and profile["web_conversion_rate_90d"] == 50.0 and profile["recency_days"] == 0.0


def test_out_of_range_inputs_are_counted_and_clipped(spark, job_config):
    from sa_testkit.spark_helpers import create_df
    rows = view_rows()
    rows[0]["frequency_90d"] = -4                      # reversal booked as negative visits
    frames = {Tables.V_CUSTOMER_FEATURES_LATEST: create_df(spark, rows, VIEW_DDL)}
    assembler = make_assembler(spark, job_config, frames)
    ranges = assembler.catalogue_ranges(["frequency_90d", "share_TOYS", "not_in_catalogue"])
    assert ranges["share_TOYS"] == (0.0, 1.0) and "not_in_catalogue" not in ranges
    frame = assembler.assemble(["frequency_90d", "share_TOYS"])
    assert assembler.stats["feature_range_violations"] == 1
    values = dict((r["customer_sk"], r["frequency_90d"]) for r in frame.collect())
    assert values[1] == 0.0 and values[2] == 2.0
    config = job_config.with_overrides({"models.defaults.clip_feature_ranges": False})
    raw = make_assembler(spark, config, frames).assemble(["frequency_90d"])
    assert dict((r["customer_sk"], r["frequency_90d"]) for r in raw.collect())[1] == -4.0
