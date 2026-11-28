"""Tests for store_analytics.ingestion.jdbc_extracts (whitelisted pushdown, store / FX / CRM extracts)."""
import csv
import datetime
import os

import pytest

from sa_testkit import sample_rows
from sa_testkit.fakes import RecordingSqlRunner
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io

from store_analytics.common import hive_utils, jdbc_utils
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.ingestion import jdbc_extracts as je
from store_analytics.ingestion.feed_registry import JdbcExtractSpec, get_jdbc_extract_spec


def reference_rows(sample_data_dir, name):
    path = os.path.join(str(sample_data_dir), "reference", "%s_extract_20240115.csv" % name)
    with open(path) as handle:
        return list(csv.DictReader(handle))


@pytest.fixture
def jdbc_calls(monkeypatch):
    calls = []
    frames = {}

    def fake_read(spark, source_name, table_or_query, config, partition_column=None, lower_bound=None,
                  upper_bound=None, num_partitions=None, predicates=None):
        calls.append({"source": source_name, "query": table_or_query, "partition_column": partition_column,
                      "num_partitions": num_partitions, "lower_bound": lower_bound})
        return frames[source_name]

    monkeypatch.setattr(jdbc_utils, "read_jdbc_table", fake_read)
    return calls, frames


def as_frame(spark, rows):
    columns = list(rows[0])
    return spark.createDataFrame([tuple(r[c] if r[c] != "" else None for c in columns) for r in rows],
                                 ", ".join("%s string" % c for c in columns))


# ---------------------------------------------------------------------------------------------
# pushdown queries (whitelist)
# ---------------------------------------------------------------------------------------------
def test_build_extract_query_full_and_window(job_config):
    store = get_jdbc_extract_spec("store_master", job_config)
    query = je.build_extract_query(store)
    assert query.startswith("(SELECT store_id, store_name") and query.endswith("FROM dbo.store_master) q")
    fx = get_jdbc_extract_spec("fx_rates", job_config)
    windowed = je.build_extract_query(fx, datetime.date(2024, 1, 8), datetime.date(2024, 1, 15))
    assert "WHERE rate_date >= DATE '2024-01-08' AND rate_date < DATE '2024-01-16'" in windowed
    crm = get_jdbc_extract_spec("crm_customer_full", job_config)
    assert "TO_DATE('2024-01-15', 'YYYY-MM-DD')" in je.build_extract_query(crm, datetime.date(2024, 1, 15))


def test_build_extract_query_refuses_unlisted_tables():
    spec = JdbcExtractSpec.from_dict("store_master", {"source": "erp", "source_table": "dbo.payroll",
                                                      "target_table": "synth_stage.stg_store"})
    with pytest.raises(ConfigError):
        je.build_extract_query(spec)
    unknown = JdbcExtractSpec.from_dict("hr_people", {"source": "erp", "source_table": "dbo.people",
                                                      "target_table": "synth_stage.x"})
    with pytest.raises(ConfigError):
        je.build_extract_query(unknown)
    bad_column = JdbcExtractSpec.from_dict("fx_rates", {"source": "finance", "source_table": "fin.daily_fx_rates",
                                                        "target_table": "synth_stage.stg_fx_rates",
                                                        "incremental_column": "rate; DROP TABLE x"})
    with pytest.raises(ConfigError):
        je.build_extract_query(bad_column, datetime.date(2024, 1, 1))
    with pytest.raises(TypeError):
        je._date_literal("erp", "2024-01-01")


# ---------------------------------------------------------------------------------------------
# store master
# ---------------------------------------------------------------------------------------------
def test_store_master_extract(spark, job_config, jdbc_calls, sample_data_dir, run_date):
    calls, frames = jdbc_calls
    rows = reference_rows(sample_data_dir, "store_master")
    duplicate = dict(rows[0], store_name="Old name", last_modified_ts="2023-01-01 00:00:00")
    frames["erp"] = as_frame(spark, rows + [duplicate])
    job = je.StoreMasterJdbcExtractJob(spark, job_config, run_date)
    captured = stub_job_io(job, {Tables.STG_STORE: sample_rows.stg_store_rows()})
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    assert calls[0]["source"] == "erp" and calls[0]["partition_column"] is None
    out = captured[Tables.STG_STORE]
    stores = dict((r["store_id"], r) for r in rows_as_dicts(out))
    assert len(stores) == len(rows) == result.metrics["records_loaded"]
    assert result.metrics["duplicate_store_rows"] == 1
    assert stores["S0101"]["store_name"] != "Old name"
    assert stores["S0101"]["address"]["city"] == "Port Alder"
    assert stores["S0101"]["open_date"] == datetime.date(2009, 3, 1)
    canadian = [s for s in stores.values() if s["address"]["country_cd"] == "CA"]
    assert canadian and all(s["currency_cd"] == "CAD" for s in canadian)


def test_store_master_drop_guard(spark, job_config, jdbc_calls, sample_data_dir, run_date):
    calls, frames = jdbc_calls
    frames["erp"] = as_frame(spark, reference_rows(sample_data_dir, "store_master")[:5])
    current = [dict(sample_rows.stg_store_rows()[0], store_id="S%04d" % (100 + i)) for i in range(20)]
    job = je.StoreMasterJdbcExtractJob(spark, job_config, run_date)
    stub_job_io(job, {Tables.STG_STORE: current})
    result = job.run()
    assert result.status == STATUS_FAILED and "JDBC_ROW_DROP" in result.error


def test_transform_store_master_defaults(spark):
    row = {"store_id": " s0150 ", "store_name": "X", "store_format": "super", "region_cd": "R04",
           "district_cd": "ds401", "address_line1": "1 Way", "city": "Seabright", "state_cd": "bc",
           "postal_cd": "V8A 1B3", "country_cd": "ca", "latitude": "123.5", "longitude": "-123.1",
           "open_date": "2020-01-01", "close_date": None, "sq_footage": "50000", "manager_emp_id": "E900999",
           "timezone": None, "currency_cd": None, "last_modified_ts": "2024-01-14 23:40:11"}
    out = rows_as_dicts(je.transform_store_master(as_frame(spark, [row]), datetime.datetime(2024, 1, 16)))[0]
    assert out["store_id"] == "S0150" and out["store_format"] == "SUPER"
    assert out["latitude"] is None and out["longitude"] == -123.1
    assert out["timezone"] == "America/Vancouver" and out["currency_cd"] == "CAD"


# ---------------------------------------------------------------------------------------------
# FX rates
# ---------------------------------------------------------------------------------------------
def test_fx_extract_adds_inverse_pairs_and_runs_gap_fill(spark, job_config, jdbc_calls, sample_data_dir, run_date):
    calls, frames = jdbc_calls
    rows = reference_rows(sample_data_dir, "fx_rates")
    one_way = [r for r in rows if r["from_currency_cd"] == "CAD"]
    frames["finance"] = as_frame(spark, one_way)
    job = je.FxRatesJdbcExtractJob(spark, job_config, run_date, params={"backfill_gaps": "true"})
    job.sql = RecordingSqlRunner()
    captured = stub_job_io(job, {Tables.STG_FX_RATES: []})
    result = job.run()
    assert result.status in (STATUS_SUCCESS, STATUS_PARTIAL), result.error
    out = rows_as_dicts(captured[Tables.STG_FX_RATES])
    assert len(out) == 2 * len(one_way)
    usd_cad = [r for r in out if r["from_currency_cd"] == "USD"]
    cad_usd = dict((r["rate_dt"], r) for r in out if r["from_currency_cd"] == "CAD")
    for row in usd_cad:
        assert float(row["rate"]) * float(cad_usd[row["rate_dt"]]["rate"]) == pytest.approx(1.0, rel=1e-6)
        assert row["is_carried_forward"] is False
    assert "WHERE rate_date >= DATE '2024-01-08'" in calls[0]["query"]
    job.sql.assert_ran("staging/stg_fx_rates_backfill.hql", start_dt="2024-01-08", end_dt="2024-01-15")
    assert result.metrics["missing_weekday_rates"] >= 0


def test_fx_large_move_is_partial(spark, job_config, jdbc_calls, run_date):
    calls, frames = jdbc_calls
    frames["finance"] = as_frame(spark, [
        {"rate_date": "2024-01-12", "from_currency_cd": "CAD", "to_currency_cd": "USD", "rate": "0.74",
         "rate_type": "DAILY_CLOSE", "source_ts": "2024-01-12 21:00:00"},
        {"rate_date": "2024-01-15", "from_currency_cd": "CAD", "to_currency_cd": "USD", "rate": "0.95",
         "rate_type": "DAILY_CLOSE", "source_ts": "2024-01-15 21:00:00"},
        {"rate_date": "2024-01-15", "from_currency_cd": "EUR", "to_currency_cd": "USD", "rate": "1.09",
         "rate_type": "DAILY_CLOSE", "source_ts": "2024-01-15 21:00:00"},
    ])
    job = je.FxRatesJdbcExtractJob(spark, job_config, run_date)
    captured = stub_job_io(job, {Tables.STG_FX_RATES: []})
    result = job.run()
    assert result.status == STATUS_PARTIAL
    assert result.metrics["large_daily_moves"] == 2  # both directions
    assert result.metrics["records_loaded"] == 4      # EUR is not a supported currency
    assert result.metrics["missing_weekday_rates"] == 4


# ---------------------------------------------------------------------------------------------
# CRM full extract
# ---------------------------------------------------------------------------------------------
def crm_rows():
    rows = []
    for index, record in enumerate(r for r in sample_rows.raw_customer_master_rows() if r["cdc_op"] != "D"):
        rows.append({
            "CUSTOMER_ID_NUM": str(40021000 + index), "CUSTOMER_REF": record["customer_ref"],
            "LOYALTY_ID": record["loyalty_id"] or "", "FIRST_NAME": record["first_name"],
            "LAST_NAME": record["last_name"], "EMAIL": record["email"], "PHONE": record["phone"],
            "BIRTH_DATE": record["birth_date"], "GENDER_CD": record["gender_cd"],
            "ADDRESS_LINE1": record["address_line1"], "CITY": record["city"], "REGION_CD": record["region_cd"],
            "POSTAL_CD": record["postal_cd"], "COUNTRY_CD": record["country_cd"],
            "ENROLLMENT_DATE": record["enrollment_date"], "LOYALTY_TIER": record["loyalty_tier"],
            "MARKETING_OPT_IN": "1" if record["marketing_opt_in"] == "Y" else "0",
            "PREFERRED_STORE_ID": record["preferred_store_id"], "LAST_UPDATE_TS": record["cdc_ts"],
        })
    return rows


def test_crm_full_extract_skips_while_cdc_flows(spark, job_config, fake_hdfs, run_date):
    fake_hdfs.write_file("/data/synthmart/control/customer_master/20240114/_INGEST_STATS.json", "{}")
    result = je.CrmCustomerFullExtractJob(spark, job_config, run_date).run()
    assert result.status == STATUS_SKIPPED


def test_crm_full_extract_writes_raw_partition(spark, job_config, fake_hdfs, jdbc_calls, monkeypatch, run_date):
    calls, frames = jdbc_calls
    frames["crm"] = as_frame(spark, crm_rows())
    registered = []
    monkeypatch.setattr(hive_utils, "add_partition",
                        lambda spark, table, spec, location=None, if_not_exists=True:
                        registered.append((table, dict(spec), location)))
    config = job_config.with_overrides({"ingestion.local_fs_root": fake_hdfs.root})
    partition = "/data/synthmart/raw/customer_master/ingest_dt=2024-01-15"
    fake_hdfs.write_file(partition + "/CUST_CDC_20240115.dat", "header\n")
    job = je.CrmCustomerFullExtractJob(spark, config, run_date, params={"output_files": "2"})
    result = job.run()
    assert result.status == STATUS_SUCCESS, result.error
    assert calls[0]["partition_column"] == "CUSTOMER_ID_NUM" and calls[0]["num_partitions"] == 24
    files = [p for p in fake_hdfs.files_under(partition) if "CRM_FULL_20240115_" in p]
    assert len(files) == result.metrics["files_written"] >= 1
    assert fake_hdfs.exists(partition + "/CUST_CDC_20240115.dat")  # the CDC file stays
    lines = [line for p in files for line in fake_hdfs.read_file(p).splitlines() if line]
    header = lines[0].split("|")
    from store_analytics.common.schema_registry import column_names
    assert header == list(column_names(Tables.RAW_CUSTOMER_MASTER))
    data = [line.split("|") for line in lines if not line.startswith("customer_ref|")]
    assert len(data) == len(crm_rows()) == result.metrics["records_loaded"]
    assert set(row[header.index("cdc_op")] for row in data) == {"U"}
    assert set(row[header.index("marketing_opt_in")] for row in data) <= {"Y", "N"}
    assert registered == [(Tables.RAW_CUSTOMER_MASTER, {"ingest_dt": "2024-01-15"}, "hdfs://nameservice1" + partition)]
