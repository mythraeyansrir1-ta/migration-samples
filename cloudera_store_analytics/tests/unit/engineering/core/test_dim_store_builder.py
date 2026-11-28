"""Tests for engineering.core.dim_store_builder."""
import datetime

import pytest

from store_analytics.common import business_rules
from store_analytics.common.constants import STATUS_SUCCESS, UNKNOWN_SK
from store_analytics.common.exceptions import DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.core import dim_store_builder as dsb

from sa_testkit.builders import dim_store_df, stg_store_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)
LOAD_TS = "2024-01-16 02:45:00"


def stage_rows(spark, changes=None, drop=(), extra=()):
    rows = rows_as_dicts(stg_store_df(spark))
    result = []
    for row in rows:
        if row["store_id"] in drop:
            continue
        row.update((changes or {}).get(row["store_id"], {}))
        result.append(row)
    result.extend(extra)
    return table_df(spark, Tables.STG_STORE, result)


def by_store(df):
    return dict((r["store_id"], r) for r in rows_as_dicts(df) if r["store_sk"] != UNKNOWN_SK)


def new_store(store_id="S0150", region="R02", open_date=datetime.date(2024, 1, 7)):
    return {"store_id": store_id, "store_name": "SynthMart Willow Bend Express", "store_format": "EXPRESS",
            "region_cd": region, "district_cd": "DS202",
            "address": {"line1": "150 Example Way", "city": "Willow Bend", "state_cd": "IA", "postal_cd": "52241",
                        "country_cd": "US"},
            "latitude": 41.6, "longitude": -91.5, "open_date": open_date, "sq_footage": 26000,
            "timezone": "America/Chicago", "currency_cd": "USD", "extract_ts": "2024-01-16 00:30:00"}


def test_first_load_numbers_stores_and_adds_unknown_member(spark):
    dim = dsb.build_dim_store(stg_store_df(spark), None, RUN_DATE, load_ts=LOAD_TS)
    assert tuple(dim.columns) == dsb.DIM_STORE_COLUMNS
    stores = by_store(dim)
    assert sorted(r["store_sk"] for r in stores.values()) == list(range(1, 8))
    unknown = [r for r in rows_as_dicts(dim) if r["store_sk"] == UNKNOWN_SK]
    assert len(unknown) == 1 and unknown[0]["store_name"] == "Unknown store"
    assert stores["S0109"]["region_name"] == "Coastal" and stores["S0900"]["region_name"] == "Online"
    assert stores["S0101"]["geo"] == {"latitude": 47.21, "longitude": -122.41}


def test_comparable_flag_matches_the_business_rule(spark):
    dim = by_store(dsb.build_dim_store(stg_store_df(spark), dim_store_df(spark), RUN_DATE, min_periods=13))
    for store_id, row in dim.items():
        expected = business_rules.is_comparable_store(row["open_date"], RUN_DATE, 13)
        assert row["is_comparable"] is expected, store_id
    assert dim["S0112"]["is_comparable"] is False and dim["S0101"]["is_comparable"] is True
    assert all(row["is_active"] for row in dim.values())


@pytest.mark.parametrize("open_date", [datetime.date(2022, 12, 4), datetime.date(2022, 12, 5),
                                       datetime.date(2023, 1, 1), datetime.date(2023, 1, 29)])
def test_comparable_boundaries(spark, open_date):
    stage = stage_rows(spark, drop=[r["store_id"] for r in rows_as_dicts(stg_store_df(spark))],
                       extra=[new_store(open_date=open_date)])
    for as_of in (datetime.date(2023, 12, 30), datetime.date(2024, 1, 15), datetime.date(2024, 2, 3)):
        row = by_store(dsb.build_dim_store(stage, None, as_of))["S0150"]
        assert row["is_comparable"] is business_rules.is_comparable_store(open_date, as_of, 13), (open_date, as_of)


def test_scd1_changes_keep_keys_and_retire_missing_stores(spark):
    existing = dsb.build_dim_store(stg_store_df(spark), dim_store_df(spark), RUN_DATE, load_ts="2024-01-15 02:45:00")
    existing = existing.localCheckpoint()
    stage = stage_rows(spark, changes={"S0102": {"store_name": "SynthMart Bayview Super"}}, drop=["S0104"],
                       extra=[new_store(), new_store("S0151", region="R99")])
    rejected = []
    dim = dsb.build_dim_store(stage, existing, RUN_DATE + datetime.timedelta(days=1), load_ts=LOAD_TS,
                              rejected_out=rejected)
    stores = by_store(dim)
    assert stores["S0102"]["store_sk"] == 2 and stores["S0102"]["store_name"] == "SynthMart Bayview Super"
    assert str(stores["S0102"]["load_ts"]) == LOAD_TS
    assert str(stores["S0101"]["load_ts"]) == "2024-01-15 02:45:00", "unchanged stores keep their load_ts"
    assert stores["S0150"]["store_sk"] == 14
    assert stores["S0104"]["store_sk"] == 4 and stores["S0104"]["is_active"] is False
    assert stores["S0104"]["close_date"] == datetime.date(2024, 1, 16)
    assert "S0151" not in stores
    assert [r["reject_reason"] for r in rows_as_dicts(rejected[0])] == ["UNKNOWN_REGION"]
    changes = dsb.classify_store_changes(dim, existing)
    assert changes == {"new": 1, "changed": 1, "unchanged": 5, "retired": 1}


def test_closed_store_is_inactive_and_not_comparable(spark):
    stage = stage_rows(spark, changes={"S0103": {"close_date": datetime.date(2024, 1, 10)}})
    stores = by_store(dsb.build_dim_store(stage, None, RUN_DATE))
    assert stores["S0103"]["is_active"] is False and stores["S0103"]["is_comparable"] is False


def test_currency_mismatches(spark):
    stage = stage_rows(spark, changes={"S0109": {"currency_cd": "USD"}})
    dim = dsb.build_dim_store(stage, None, RUN_DATE)
    assert [r["store_id"] for r in rows_as_dicts(dsb.currency_mismatches(dim))] == ["S0109"]


def test_job_end_to_end(spark, job_config):
    job = dsb.DimStoreBuildJob(spark, job_config, RUN_DATE)
    captured = stub_job_io(job, {Tables.STG_STORE: stg_store_df(spark), Tables.DIM_STORE: dim_store_df(spark)})
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["stores"] == 7 and result.metrics["comparable_stores"] == 6
    assert result.metrics["active_stores"] == 7 and result.metrics["rejected_rows"] == 0
    written = by_store(captured[Tables.DIM_STORE])
    assert written["S0900"]["store_sk"] == 13


def test_job_fails_on_empty_extract_and_too_many_rejects(spark, job_config):
    job = dsb.DimStoreBuildJob(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.STG_STORE: [], Tables.DIM_STORE: dim_store_df(spark)})
    with pytest.raises(DataQualityError):
        job.run(raise_on_failure=True)
    bad = [new_store("S01%02d" % i, region="R99") for i in range(60, 70)]
    job = dsb.DimStoreBuildJob(spark, job_config, RUN_DATE)
    stub_job_io(job, {Tables.STG_STORE: stage_rows(spark, extra=bad), Tables.DIM_STORE: dim_store_df(spark)})
    with pytest.raises(DataQualityError) as err:
        job.run(raise_on_failure=True)
    assert err.value.rule_id == "DIM_STORE_REJECTS"
