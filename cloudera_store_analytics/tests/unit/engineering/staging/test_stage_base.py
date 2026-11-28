"""Unit tests for engineering.staging.stage_base (helpers + template with a toy job)."""
import datetime
import decimal
import json
import os

import pytest
from pyspark.sql import functions as F

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.engineering.dedup_engine import LatestRecordStrategy
from store_analytics.engineering.staging.stage_base import (
    SqlStageJob,
    StageJob,
    apply_reject_rules,
    clean_string,
    conform_to_table,
    map_codes,
    parse_amount,
    parse_date,
    parse_flag,
    parse_int,
    parse_timestamp,
    reject_profile,
    reject_rule,
)

from sa_testkit import sample_rows
from sa_testkit.builders import raw_df
from sa_testkit.fakes import RecordingSqlRunner
from sa_testkit.spark_helpers import stub_job_io, table_df

pytestmark = pytest.mark.spark


class ToyReturnsJob(StageJob):
    """Minimal staging job over the returns feed."""

    job_name = "stage_toy_returns"
    pipeline = "daily_sales"
    input_tables = (Tables.RAW_RETURNS, Tables.STG_RETURNS)
    output_tables = (Tables.STG_RETURNS,)
    feed = "returns"
    source_table = Tables.RAW_RETURNS
    target_table = Tables.STG_RETURNS
    target_partition_col = "return_dt"
    merge_key_cols = ("return_id",)
    check_late_arrivals = True
    reject_rules = (reject_rule("BAD_QTY", "return_qty IS NULL OR return_qty <= 0"),)

    def transform(self, df):
        ts = parse_timestamp("return_ts")
        return df.select(clean_string("return_id", upper=True).alias("return_id"),
                         clean_string("store_id").alias("store_id"),
                         clean_string("sku_id").alias("sku_id"),
                         parse_int("return_qty").alias("return_qty"),
                         parse_amount("refund_amt").alias("refund_amt"),
                         ts.alias("return_ts"), F.col("ingest_dt"),
                         F.date_format(ts, "yyyy-MM-dd").alias("return_dt"))

    def dedup_strategy(self):
        return LatestRecordStrategy(["return_id"], ["return_ts"])


class ToySqlJob(SqlStageJob):
    job_name = "stage_toy_sql"
    pipeline = "promo_pricing"
    input_tables = (Tables.RAW_PRICE_HISTORY,)
    output_tables = (Tables.STG_PRICE_HISTORY,)
    feed = "price_history"
    target_table = Tables.STG_PRICE_HISTORY
    sql_file = "staging/stg_price_history_load.hql"


def _toy(spark, job_config, run_date, rows=None, existing=None, **params):
    job = ToyReturnsJob(spark, job_config, run_date, params=params)
    captured = stub_job_io(job, {
        Tables.RAW_RETURNS: raw_df(spark, "returns", rows if rows is not None else sample_rows.raw_returns_rows()),
        Tables.STG_RETURNS: existing if existing is not None else table_df(spark, Tables.STG_RETURNS),
    })
    return job, captured


def test_parsing_helpers(spark):
    df = spark.createDataFrame([(" y ", "$1,234.50", "0000123", "2024-01-15T09:41:07.000Z", "01/15/2024", "cc"),
                                ("0", "(4.00)", "-000012", "20240115094107", "20240115", "NULL"),
                                ("maybe", "abc", "1.5", "garbage", "2024-13-45", " ")],
                               "f STRING, a STRING, i STRING, t STRING, d STRING, c STRING")
    out = df.select(parse_flag("f").alias("f"), parse_amount("a").alias("a"), parse_int("i").alias("i"),
                    parse_timestamp("t").alias("t"), parse_date("d").alias("d"),
                    map_codes("c", {"CC": "CREDIT"}).alias("c")).collect()
    assert [r["f"] for r in out] == [True, False, None]
    assert [r["a"] for r in out] == [decimal.Decimal("1234.50"), decimal.Decimal("-4.00"), None]
    assert [r["i"] for r in out] == [123, -12, None]
    assert out[0]["t"] == datetime.datetime(2024, 1, 15, 9, 41, 7)
    assert out[1]["t"] == datetime.datetime(2024, 1, 15, 9, 41, 7)
    assert out[2]["t"] is None
    assert out[0]["d"] == datetime.date(2024, 1, 15) and out[1]["d"] == datetime.date(2024, 1, 15)
    assert [r["c"] for r in out] == ["CREDIT", None, None]


def test_apply_reject_rules_first_match_wins(spark):
    df = spark.createDataFrame([(1, None), (-1, "x"), (5, "x")], "qty INT, code STRING")
    rules = [reject_rule("NO_CODE", "code IS NULL"), reject_rule("NEG_QTY", F.col("qty") < 0),
             reject_rule("ALSO_NEG", "qty < 0")]
    valid, rejected = apply_reject_rules(df, rules)
    assert [r["qty"] for r in valid.collect()] == [5]
    assert dict((r["qty"], r["reject_reason"]) for r in rejected.collect()) == {1: "NO_CODE", -1: "NEG_QTY"}
    assert reject_profile(rejected) == {"NO_CODE": 1, "NEG_QTY": 1}
    with pytest.raises(ConfigError):
        apply_reject_rules(df, [reject_rule("DUP", "qty < 0"), reject_rule("DUP", "qty > 0")])
    with pytest.raises(ConfigError):
        reject_rule("lower_case", "qty < 0")
    same, none = apply_reject_rules(df, [])
    assert same is df and none.count() == 0


def test_conform_to_table_orders_and_casts(spark):
    df = spark.createDataFrame([("2024-01-15", "RTN000900101", "3")], "return_dt STRING, return_id STRING, return_qty STRING")
    out = conform_to_table(df, Tables.STG_RETURNS)
    assert out.columns[0] == "return_id" and out.columns[-1] == "return_dt"
    assert dict(out.dtypes)["return_qty"] == "int"
    assert out.collect()[0]["refund_amt"] is None


def test_template_metrics_and_reconciliation(spark, job_config, run_date):
    rows = sample_rows.raw_returns_rows()
    rows = rows + [dict(rows[0]), dict(rows[1], return_id="RTN000900150", return_qty="0")]
    job, captured = _toy(spark, job_config, run_date, rows=rows, write_rejects="false", max_reject_pct="25")
    metrics = job.run(raise_on_failure=True).metrics
    assert (metrics["source_rows"], metrics["rejected_rows"], metrics["duplicate_rows"], metrics["written_rows"]) == \
        (6, 1, 1, 4)
    assert metrics["recon_balanced"] is True
    assert metrics["rejects.BAD_QTY"] == 1
    assert metrics["late_arrival.on_time_rows"] == 4
    assert captured.calls == [(Tables.STG_RETURNS, "overwrite", None)]


def test_write_rejects_json(spark, job_config, run_date, tmp_path, monkeypatch):
    rows = sample_rows.raw_returns_rows()
    rows.append(dict(rows[0], return_id="RTN000900150", return_qty="-1"))
    job, _ = _toy(spark, job_config, run_date, rows=rows, ignore_reject_threshold="true")
    local_dir = str(tmp_path / "rejects")
    target = "file://" + local_dir
    monkeypatch.setattr(job, "reject_path", lambda: target)
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["reject_path"] == target
    files = [f for f in os.listdir(local_dir) if f.endswith(".json")]
    with open(os.path.join(local_dir, files[0])) as handle:
        record = json.loads(handle.readline())
    assert record["return_id"] == "RTN000900150" and record["reject_reason"] == "BAD_QTY"
    assert record["reject_run_id"] == job.run_id
    default_path = ToyReturnsJob(spark, job_config, run_date).reject_path()
    assert default_path == "/data/synthmart/reject/returns/20240115/stage/stage_toy_returns"


def test_merge_lineage_modes(spark, job_config, run_date, tmp_path):
    staged = sample_rows.stg_returns_rows()
    staged[0].update({"return_id": "RTN000900077", "ingest_dt": "2024-01-14"})
    for mode in ("none", "local_checkpoint"):
        config = job_config.with_overrides({"staging.merge_lineage_mode": mode})
        job, captured = _toy(spark, config, run_date, existing=table_df(spark, Tables.STG_RETURNS, staged[:1]),
                             write_rejects="false")
        metrics = job.run(raise_on_failure=True).metrics
        assert metrics["merged_existing_rows"] == 1
        assert captured[Tables.STG_RETURNS].count() == 5
    bad = ToyReturnsJob(spark, job_config.with_overrides({"staging.merge_lineage_mode": "magic"}), run_date)
    with pytest.raises(ConfigError):
        bad.break_lineage(spark.range(1))


def test_config_driven_dedup_override(spark, job_config, run_date):
    rows = sample_rows.raw_returns_rows()
    rows = rows + [dict(rows[0])]
    config = job_config.with_overrides({"staging.returns.dedup": {"strategy": "none"}})
    job, captured = _toy(spark, config, run_date, rows=rows, write_rejects="false")
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["duplicate_rows"] == 0 and metrics["written_rows"] == 5


def test_ingest_date_param_and_marker(spark, job_config, run_date):
    job = ToyReturnsJob(spark, job_config, run_date, params={"ingest_dt": "20240114"})
    assert job.ingest_date() == "2024-01-14"
    assert job.ingest_marker_condition() == "ingest_dt = '2024-01-14'"
    assert job.source_filter() == {"ingest_dt": "2024-01-14"}


def test_sql_stage_job_reject_metrics(spark, job_config, run_date):
    job = ToySqlJob(spark, job_config, run_date)
    profile = spark.createDataFrame([("LOADED", 98), ("BAD_SKU", 1), ("BAD_PRICE", 1)],
                                    "reject_reason STRING, row_cnt BIGINT")
    job.sql = RecordingSqlRunner(spark, job_config, results={ToySqlJob.sql_file: profile}, render=True)
    stub_job_io(job, {})
    metrics = job.run(raise_on_failure=True).metrics
    assert metrics["loaded_rows"] == 98 and metrics["rejected_rows"] == 2 and metrics["reject_pct"] == 2.0
    assert job.sql.params_for(ToySqlJob.sql_file)["ingest_dt"] == "2024-01-15"
