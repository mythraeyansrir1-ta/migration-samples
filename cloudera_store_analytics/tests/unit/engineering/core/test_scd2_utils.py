"""Tests for engineering.core.scd2_utils (generic SCD2 merge and helpers)."""
import datetime

import pytest

from store_analytics.common.exceptions import DataQualityError
from store_analytics.engineering.core import scd2_utils
from store_analytics.engineering.core.scd2_utils import apply_scd2, compute_scd_hash

from sa_testkit.spark_helpers import create_df, rows_as_dicts

pytestmark = pytest.mark.spark

DIM_DDL = ("member_sk BIGINT, member_id STRING, name STRING, tier STRING, scd_hash STRING, "
           "effective_start_ts TIMESTAMP, effective_end_ts TIMESTAMP, is_current BOOLEAN, is_deleted BOOLEAN, "
           "load_ts TIMESTAMP")
INCOMING_DDL = "member_id STRING, name STRING, tier STRING, change_ts TIMESTAMP, is_deleted BOOLEAN"
HIGH = datetime.datetime(9999, 12, 31, 23, 59, 59)
LOAD_TS = "2024-01-16 03:00:00"
TRACKED = ["name", "tier"]


def ts(text):
    return datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S")


def hashed_dim(spark, rows, ddl=DIM_DDL):
    frame = create_df(spark, rows, ddl)
    hashed = compute_scd_hash(frame.drop("scd_hash"), TRACKED)
    return hashed.select(*frame.columns)


@pytest.fixture
def dimension(spark):
    return hashed_dim(spark, [
        {"member_sk": 1, "member_id": "M1", "name": "Ava Testerson", "tier": "SILVER",
         "effective_start_ts": "2023-05-01 00:00:00", "effective_end_ts": HIGH, "is_current": True,
         "is_deleted": False, "load_ts": "2023-05-02 03:00:00"},
        {"member_sk": 2, "member_id": "M2", "name": "Noah Sampleton", "tier": "BASIC",
         "effective_start_ts": "2022-01-01 00:00:00", "effective_end_ts": "2023-06-30 23:59:59", "is_current": False,
         "is_deleted": False, "load_ts": "2022-01-02 03:00:00"},
        {"member_sk": 3, "member_id": "M2", "name": "Noah Sampleton", "tier": "GOLD",
         "effective_start_ts": "2023-07-01 00:00:00", "effective_end_ts": HIGH, "is_current": True,
         "is_deleted": False, "load_ts": "2023-07-02 03:00:00"},
        {"member_sk": 4, "member_id": "M3", "name": "Mia Exampleton", "tier": "BASIC",
         "effective_start_ts": "2023-01-01 00:00:00", "effective_end_ts": HIGH, "is_current": True,
         "is_deleted": False, "load_ts": "2023-01-02 03:00:00"},
    ])


def merge(dimension, incoming, **kwargs):
    kwargs.setdefault("delete_flag_col", "is_deleted")
    return apply_scd2(dimension, incoming, ["member_id"], TRACKED, "change_ts", "member_sk", load_ts=LOAD_TS,
                      **kwargs)


def by_key(df):
    rows = rows_as_dicts(df, order_by=["member_id", "effective_start_ts"])
    result = {}
    for row in rows:
        result.setdefault(row["member_id"], []).append(row)
    return result


def test_compute_scd_hash_is_stable_and_ignores_map_key_order(spark):
    frame = create_df(spark, [
        {"k": "a", "v": None, "attrs": {"b": "1", "a": "2"}},
        {"k": "b", "v": "", "attrs": {"a": "2", "b": "1"}},
    ], "k STRING, v STRING, attrs MAP<STRING,STRING>")
    hashes = dict((r["k"], r) for r in rows_as_dicts(compute_scd_hash(frame, ["attrs"], out_col="h")))
    assert hashes["a"]["h"] == hashes["b"]["h"]
    assert len(hashes["a"]["h"]) == 64
    with_null = dict((r["k"], r["h"]) for r in rows_as_dicts(compute_scd_hash(frame, ["v"], out_col="h")))
    assert with_null["a"] != with_null["b"], "NULL and empty string must hash differently"
    assert "_sa_h_attrs" not in compute_scd_hash(frame, ["attrs"]).columns


def test_insert_update_and_unchanged(spark, dimension):
    incoming = create_df(spark, [
        {"member_id": "M1", "name": "Ava Testerson", "tier": "GOLD", "change_ts": "2024-01-15 08:15:00"},
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "BASIC", "change_ts": "2024-01-15 09:00:00"},
        {"member_id": "M9", "name": "Ivy Demoski", "tier": "BASIC", "change_ts": "2024-01-15 10:00:00"},
    ], INCOMING_DDL)
    result = merge(dimension, incoming)
    assert (result.inserted, result.updated, result.unchanged, result.deleted) == (1, 1, 2, 0)
    assert result.details["unchanged_records"] == 1
    assert result.details["new_versions"] == 2

    versions = by_key(result.dimension_df)
    m1 = versions["M1"]
    assert [v["tier"] for v in m1] == ["SILVER", "GOLD"]
    assert m1[0]["effective_end_ts"] == ts("2024-01-15 08:14:59")
    assert m1[0]["is_current"] is False and m1[0]["load_ts"] == ts(LOAD_TS)
    assert m1[1]["effective_start_ts"] == ts("2024-01-15 08:15:00")
    assert m1[1]["effective_end_ts"] == HIGH and m1[1]["is_current"] is True
    assert m1[1]["member_sk"] in (5, 6)
    assert len(versions["M3"]) == 1 and versions["M3"][0]["load_ts"] == ts("2023-01-02 03:00:00")
    assert versions["M9"][0]["member_sk"] in (5, 6) and versions["M9"][0]["is_deleted"] is False
    assert len(versions["M2"]) == 2, "history rows of untouched keys pass through"
    assert sorted(r["member_sk"] for r in rows_as_dicts(result.dimension_df)) == [1, 2, 3, 4, 5, 6]


def test_several_changes_in_one_batch_form_a_chain(spark, dimension):
    incoming = create_df(spark, [
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "GOLD", "change_ts": "2024-01-15 12:00:00"},
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "SILVER", "change_ts": "2024-01-15 07:00:00"},
        # same content as the 07:00 record: no extra version
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "SILVER", "change_ts": "2024-01-15 09:30:00"},
        # exact duplicate delivery of the same instant
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "GOLD", "change_ts": "2024-01-15 12:00:00"},
    ], INCOMING_DDL)
    result = merge(dimension, incoming)
    m3 = by_key(result.dimension_df)["M3"]
    assert [v["tier"] for v in m3] == ["BASIC", "SILVER", "GOLD"]
    assert m3[0]["effective_end_ts"] == ts("2024-01-15 06:59:59")
    assert m3[1]["effective_end_ts"] == ts("2024-01-15 11:59:59") and not m3[1]["is_current"]
    assert m3[2]["is_current"] and m3[2]["effective_end_ts"] == HIGH
    assert m3[1]["member_sk"] < m3[2]["member_sk"], "keys follow the effective order"
    assert result.details["duplicate_records"] == 1
    assert result.details["unchanged_records"] == 1
    assert result.updated == 1 and result.inserted == 0


def test_late_records_are_ignored_or_rejected(spark, dimension):
    incoming = create_df(spark, [
        {"member_id": "M2", "name": "Noah Sampleton", "tier": "PLATINUM", "change_ts": "2023-06-01 00:00:00"},
    ], INCOMING_DDL)
    result = merge(dimension, incoming)
    assert result.details["late_records"] == 1
    assert result.updated == 0 and result.unchanged == 3
    assert [v["tier"] for v in by_key(result.dimension_df)["M2"]] == ["BASIC", "GOLD"]
    with pytest.raises(DataQualityError):
        merge(dimension, incoming, late_policy="error")


def test_soft_delete_orphan_delete_and_reactivation(spark, dimension):
    incoming = create_df(spark, [
        {"member_id": "M1", "name": "Ava Testerson", "tier": "SILVER", "change_ts": "2024-01-15 01:00:00",
         "is_deleted": True},
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "BASIC", "change_ts": "2024-01-15 02:00:00",
         "is_deleted": True},
        {"member_id": "M3", "name": "Mia Exampleton", "tier": "BASIC", "change_ts": "2024-01-15 05:00:00",
         "is_deleted": False},
        {"member_id": "M7", "name": "Theo Placeholder", "tier": "BASIC", "change_ts": "2024-01-15 03:00:00",
         "is_deleted": True},
    ], INCOMING_DDL)
    result = merge(dimension, incoming)
    versions = by_key(result.dimension_df)
    assert versions["M1"][-1]["is_deleted"] is True and versions["M1"][-1]["is_current"] is True
    assert versions["M1"][0]["is_current"] is False
    assert [v["is_deleted"] for v in versions["M3"]] == [False, True, False]
    assert "M7" not in versions
    assert result.deleted == 1 and result.updated == 1
    assert result.details["orphan_deletes"] == 1


def test_hard_delete_closes_without_new_version(spark, dimension):
    no_flag = dimension.drop("is_deleted")
    incoming = create_df(spark, [
        {"member_id": "M1", "name": "Ava Testerson", "tier": "SILVER", "change_ts": "2024-01-15 01:00:00",
         "is_deleted": True},
    ], INCOMING_DDL)
    result = merge(no_flag, incoming)
    m1 = by_key(result.dimension_df)["M1"]
    assert len(m1) == 1
    assert m1[0]["is_current"] is False and m1[0]["effective_end_ts"] == ts("2024-01-15 00:59:59")
    assert result.deleted == 1
    report = scd2_utils.scd2_integrity_report(result.dimension_df, ["member_id"], sk_col="member_sk")
    assert report["no_current"] == 1 and report["multiple_current"] == 0


def test_literal_effective_timestamp_and_no_counts(spark, dimension):
    incoming = create_df(spark, [{"member_id": "M2", "name": "Noah Sampleton", "tier": "PLATINUM"}],
                         "member_id STRING, name STRING, tier STRING")
    result = apply_scd2(dimension, incoming, "member_id", TRACKED, datetime.datetime(2024, 1, 15, 6, 0, 0),
                        "member_sk", compute_counts=False)
    assert result.inserted is None and result.details == {}
    m2 = by_key(result.dimension_df)["M2"]
    assert m2[-1]["effective_start_ts"] == ts("2024-01-15 06:00:00")
    assert m2[-1]["is_deleted"] is None


def test_integrity_report_and_assertion(spark, dimension):
    broken = dimension.union(hashed_dim(spark, [
        {"member_sk": 9, "member_id": "M1", "name": "Ava Testerson", "tier": "GOLD",
         "effective_start_ts": "2023-12-01 00:00:00", "effective_end_ts": HIGH, "is_current": True,
         "is_deleted": False},
    ]))
    report = scd2_utils.scd2_integrity_report(broken, ["member_id"], sk_col="member_sk")
    assert report["multiple_current"] == 1 and report["overlapping_versions"] == 1
    with pytest.raises(DataQualityError) as err:
        scd2_utils.assert_scd2_integrity(broken, ["member_id"], sk_col="member_sk", table_name="test.dim")
    assert err.value.rule_id == "SCD2_INTEGRITY"
    assert scd2_utils.assert_scd2_integrity(dimension, ["member_id"])["keys"] == 3


def test_propagate_type1_and_helpers(spark, dimension):
    renamed = dimension.withColumn("name", dimension["name"])
    updated = renamed.where("member_sk != 3").union(hashed_dim(spark, [
        {"member_sk": 3, "member_id": "M2", "name": "Noah Q. Sampleton", "tier": "GOLD",
         "effective_start_ts": "2023-07-01 00:00:00", "effective_end_ts": HIGH, "is_current": True,
         "is_deleted": False},
    ]))
    propagated = by_key(scd2_utils.propagate_type1_columns(updated, ["member_id"], ["name"]))
    assert [v["name"] for v in propagated["M2"]] == ["Noah Q. Sampleton", "Noah Q. Sampleton"]
    as_of = scd2_utils.versions_as_of(dimension, datetime.datetime(2023, 3, 1))
    assert sorted(r["member_sk"] for r in rows_as_dicts(as_of)) == [2, 4]
    current = scd2_utils.current_versions(dimension)
    assert current.count() == 3
    checkpointed = scd2_utils.materialize_for_overwrite(dimension)
    assert checkpointed.count() == dimension.count()


def test_result_metrics_prefix(spark, dimension):
    incoming = create_df(spark, [{"member_id": "M9", "name": "Ivy Demoski", "tier": "BASIC",
                                  "change_ts": "2024-01-15 10:00:00"}], INCOMING_DDL)
    metrics = merge(dimension, incoming).metrics(prefix="scd2_")
    assert metrics["scd2_inserted"] == 1 and metrics["scd2_late_records"] == 0
    assert list(metrics)[:4] == ["scd2_inserted", "scd2_updated", "scd2_unchanged", "scd2_deleted"]
