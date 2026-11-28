"""Tests for store_analytics.features.feature_base (FeatureJob template + FeatureStoreWriter)."""
import datetime
import json

import pytest
from pyspark.sql import functions as F

from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError, DataQualityError
from store_analytics.common.table_registry import Tables
from store_analytics.features import feature_base as fb

from sa_testkit.spark_helpers import stub_job_io

D = datetime.date


class ToyStoreFeatureJob(fb.FeatureJob):
    """Writes a two-store partition of store_performance_features."""

    job_name = "feat_toy_store"
    pipeline = "exec_kpi"
    input_tables = (Tables.DIM_STORE,)
    output_tables = (Tables.FEAT_STORE_PERFORMANCE,)
    feature_table = Tables.FEAT_STORE_PERFORMANCE
    feature_group = "store_performance"
    partition_column = "fiscal_period_id"
    cadence = fb.CADENCE_PERIOD_END
    key_columns = ("store_id",)

    rows = [(1, "S0101", 1000.0, 3.5, 7), (2, "S0102", 500.0, 120.0, 8)]

    def build_features(self):
        return self.spark.createDataFrame(
            self.rows, "store_sk bigint, store_id string, net_sales_amt double, margin_pct double, extra int")

    def metadata_extra(self):
        return {"note": "toy"}


class ToyWeeklyJob(ToyStoreFeatureJob):
    job_name = "feat_toy_weekly"
    cadence = fb.CADENCE_WEEKLY


class ToyDailyJob(ToyStoreFeatureJob):
    job_name = "feat_toy_daily"
    cadence = fb.CADENCE_DAILY


@pytest.fixture
def metadata_config(job_config):
    return job_config.with_overrides({"features": {"write_metadata": True}})


def _job(cls, spark, config, run_date, **params):
    job = cls(spark, config, run_date, params=params)
    captured = stub_job_io(job, {})
    return job, captured


def test_conform_to_table_orders_casts_and_fills(spark):
    df = spark.createDataFrame([("S0101", 7, "1.239")], "store_id string, store_sk int, margin_pct string")
    out = fb.conform_to_table(df, Tables.FEAT_STORE_PERFORMANCE)
    assert out.columns[:3] == ["store_sk", "store_id", "net_sales_amt"]
    assert out.columns[-1] == "fiscal_period_id"
    types = dict(out.dtypes)
    assert types["store_sk"] == "bigint"
    assert types["margin_pct"] == "decimal(9,4)"
    row = out.collect()[0]
    assert float(row["margin_pct"]) == pytest.approx(1.239)
    assert row["net_sales_amt"] is None


def test_gate_by_cadence(spark, job_config):
    period_end = D(2024, 2, 3)   # last day of FY2023 P12
    assert _job(ToyStoreFeatureJob, spark, job_config, period_end)[0].gate() is None
    assert "fiscal period end" in _job(ToyStoreFeatureJob, spark, job_config, D(2024, 1, 15))[0].gate()
    assert _job(ToyStoreFeatureJob, spark, job_config, D(2024, 1, 15), fiscal_period_id="FY2023P11")[0].gate() is None
    assert "week end" in _job(ToyWeeklyJob, spark, job_config, D(2024, 1, 15))[0].gate()
    assert _job(ToyWeeklyJob, spark, job_config, D(2024, 1, 13))[0].gate() is None
    assert _job(ToyWeeklyJob, spark, job_config, D(2024, 1, 15), force="true")[0].gate() is None
    assert _job(ToyDailyJob, spark, job_config, D(2024, 1, 15))[0].gate() is None


def test_partition_values(spark, job_config):
    assert _job(ToyStoreFeatureJob, spark, job_config, D(2024, 1, 15))[0].partition_value() == "FY2023P12"
    assert _job(ToyWeeklyJob, spark, job_config, D(2024, 1, 13))[0].partition_value() == "2024-01-07"
    daily = _job(ToyDailyJob, spark, job_config, D(2024, 1, 15), snapshot_date="2024-01-10")[0]
    assert daily.partition_value() == "2024-01-10"
    assert daily.lookback_start(365) == D(2023, 1, 11)
    assert daily.lookback_start(1, D(2024, 1, 15)) == D(2024, 1, 15)


def test_execute_skips_off_cadence(spark, job_config):
    job, captured = _job(ToyStoreFeatureJob, spark, job_config, D(2024, 1, 15))
    metrics = job.execute()
    assert metrics["status"] == STATUS_SKIPPED
    assert not captured


def test_execute_writes_partition_and_metadata(spark, metadata_config, fake_hdfs):
    job, captured = _job(ToyStoreFeatureJob, spark, metadata_config, D(2024, 2, 3), validation_mode="warn")
    metrics = job.execute()
    assert metrics["partition"] == "FY2023P12"
    assert metrics["rows"] == 2
    written = captured[Tables.FEAT_STORE_PERFORMANCE]
    assert written.columns[-1] == "fiscal_period_id"
    assert "extra" not in written.columns
    assert set(r["fiscal_period_id"] for r in written.collect()) == {"FY2023P12"}
    assert captured.calls[0] == (Tables.FEAT_STORE_PERFORMANCE, "overwrite", ("fiscal_period_id",))

    # margin_pct 120 is outside -100..100: an ERROR issue, but warn mode still writes
    assert job.validation_report.has_errors
    path = "/data/synthmart/warehouse/features/_metadata/store_performance_features/fiscal_period_id=FY2023P12.json"
    assert job.metrics["metadata_path"] == path
    meta = json.loads(fake_hdfs.read_file(path))
    assert meta["table"] == Tables.FEAT_STORE_PERFORMANCE
    assert meta["partition"] == {"fiscal_period_id": "FY2023P12"}
    assert meta["row_count"] == 2
    assert meta["extra"] == {"note": "toy"}
    assert meta["validation"]["summary"]["errors"] >= 1
    names = [f["name"] for f in meta["features"]]
    assert "fiscal_period_id" not in names and names[0] == "store_sk"
    assert [f for f in meta["features"] if f["name"] == "margin_pct"][0]["unit"] == "pct"


def test_fail_mode_raises_before_writing(spark, job_config):
    job, captured = _job(ToyStoreFeatureJob, spark, job_config, D(2024, 2, 3), validation_mode="fail")
    with pytest.raises(DataQualityError):
        job.execute()
    assert not captured


def test_invalid_validation_mode(spark, job_config):
    job, _ = _job(ToyStoreFeatureJob, spark, job_config, D(2024, 2, 3), validation_mode="loud")
    with pytest.raises(ConfigError):
        job.execute()


def test_empty_partition_is_partial(spark, job_config):
    class EmptyJob(ToyStoreFeatureJob):
        job_name = "feat_toy_empty"
        rows = []
    job, captured = _job(EmptyJob, spark, job_config, D(2024, 2, 3))
    metrics = job.execute()
    assert metrics["status"] == STATUS_PARTIAL
    assert not captured


def test_metadata_failure_is_not_fatal(spark, metadata_config, monkeypatch):
    job, captured = _job(ToyStoreFeatureJob, spark, metadata_config, D(2024, 2, 3), validation_mode="off")

    class BrokenHdfs(object):
        def write_text(self, path, text):
            raise IOError("namenode in safe mode")

    job.writer._hdfs = BrokenHdfs()
    metrics = job.execute()
    assert metrics["rows"] is None   # validation off -> row count unknown
    assert Tables.FEAT_STORE_PERFORMANCE in captured
    assert job.metrics["metadata_write_failures"] == 1


def test_metadata_switch_off(spark, job_config):
    config = job_config.with_overrides({"features": {"write_metadata": False}})
    job, captured = _job(ToyStoreFeatureJob, spark, config, D(2024, 2, 3))

    class ExplodingHdfs(object):
        def write_text(self, path, text):
            raise AssertionError("must not be called")

    job.writer._hdfs = ExplodingHdfs()
    job.execute()
    assert Tables.FEAT_STORE_PERFORMANCE in captured


def test_run_end_to_end_success(spark, job_config):
    config = job_config.with_overrides({"features": {"write_metadata": False}})
    job, captured = _job(ToyDailyJob, spark, config, D(2024, 1, 15))
    result = job.run()
    assert result.status == STATUS_SUCCESS
    assert result.metrics["partition"] == "2024-01-15"
    assert result.metrics["validation.errors"] >= 1


def test_feature_setting_and_int_setting(spark, job_config):
    config = job_config.with_overrides({"features": {"toy_daily": {"lookback": 30}, "lookback": 60}})
    job, _ = _job(ToyDailyJob, spark, config, D(2024, 1, 15))
    assert job.feature_setting("lookback") == 30
    assert job.feature_setting("missing", "dflt") == "dflt"
    assert job.int_setting("lookback_days", "lookback", 365) == 30
    assert job.int_setting("lookback_days", "rfm_lookback_days", 1) == 365   # business.rfm_lookback_days
    override, _ = _job(ToyDailyJob, spark, config, D(2024, 1, 15), lookback_days="7")
    assert override.int_setting("lookback_days", "lookback", 365) == 7


def test_metadata_path_fallback_without_path_registry(spark, job_config):
    job, _ = _job(ToyDailyJob, spark, job_config, D(2024, 1, 15))
    job.paths = None
    path = job.writer.metadata_path(Tables.FEAT_CUSTOMER_RFM_DAILY, "snapshot_dt", "2024-01-15")
    assert path.endswith("/features/_metadata/customer_rfm_daily/snapshot_dt=2024-01-15.json")


def test_unknown_cadence_rejected(spark, job_config):
    class BadJob(ToyStoreFeatureJob):
        job_name = "feat_bad"
        cadence = "hourly"
    with pytest.raises(ConfigError):
        BadJob(spark, job_config, D(2024, 1, 15))


def test_finalize_stamps_load_ts(spark, job_config):
    job, _ = _job(ToyDailyJob, spark, job_config, D(2024, 1, 15))
    out = job.finalize(job.build_features(), "2024-01-15")
    row = out.where(F.col("store_id") == "S0101").collect()[0]
    assert row["load_ts"] is not None
    assert row["fiscal_period_id"] == "2024-01-15"
