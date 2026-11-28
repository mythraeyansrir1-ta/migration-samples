"""Tests for store_analytics.common.job_base.SparkJob using small toy jobs."""
import datetime
import sys
import types

import pytest

from store_analytics.common import job_base
from store_analytics.common.constants import STATUS_FAILED, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import (
    ConfigError,
    DataQualityError,
    JobExecutionError,
    PartitionNotFoundError,
    SchemaMismatchError,
)
from store_analytics.common.job_base import JobResult, SparkJob
from store_analytics.common.sql_runner import SqlRunner

TEST_DB = "sa_jobbase_test"
TARGET = TEST_DB + ".toy_sales"


# ---------------------------------------------------------------------------------------------
# fakes
# ---------------------------------------------------------------------------------------------
class FakeAudit(object):
    instances = []

    def __init__(self, spark, config=None, dry_run=False):
        self.dry_run = dry_run
        self.calls = []
        self.fail_start = False
        self.fail_finish = False
        FakeAudit.instances.append(self)

    def start(self, job_name, pipeline, run_date, input_tables=(), output_tables=(), run_id=None):
        if self.fail_start:
            raise JobExecutionError("audit table offline")
        self.calls.append(("start", job_name, pipeline, run_date, list(input_tables), list(output_tables), run_id))
        return run_id

    def finish(self, run_id, status, metrics=None, error_message=None):
        if self.fail_finish:
            raise RuntimeError("audit insert failed")
        self.calls.append(("finish", run_id, status, dict(metrics or {}), error_message))


class FakeHdfsPaths(object):
    def __init__(self, config=None):
        self.config = config

    def tmp_dir(self, job_name, run_id):
        return "/data/synthmart/tmp/%s/%s" % (job_name, run_id)


@pytest.fixture
def siblings(monkeypatch):
    """Stand-ins for path_registry, hive_utils, impala_utils and metrics_publisher."""
    calls = {"dynamic": [], "refresh": [], "published": []}

    path_registry = types.ModuleType("store_analytics.common.path_registry")
    path_registry.HdfsPaths = FakeHdfsPaths

    hive_utils = types.ModuleType("store_analytics.common.hive_utils")

    def set_dynamic_partition_conf(spark, config=None):
        calls["dynamic"].append(config)
        spark.conf.set("hive.exec.dynamic.partition", "true")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    hive_utils.set_dynamic_partition_conf = set_dynamic_partition_conf

    impala_utils = types.ModuleType("store_analytics.common.impala_utils")

    def refresh_table(table, partition_spec=None, config=None, dry_run=False):
        if calls.get("refresh_error"):
            raise calls["refresh_error"]
        calls["refresh"].append((table, dry_run))
    impala_utils.refresh_table = refresh_table

    metrics_publisher = types.ModuleType("store_analytics.common.metrics_publisher")

    def publish_job_result(job_result, config=None):
        if calls.get("publish_error"):
            raise calls["publish_error"]
        calls["published"].append(job_result)
        return 3
    metrics_publisher.publish_job_result = publish_job_result

    for module in (path_registry, hive_utils, impala_utils, metrics_publisher):
        monkeypatch.setitem(sys.modules, module.__name__, module)
    FakeAudit.instances = []
    monkeypatch.setattr(job_base, "AuditLogger", FakeAudit)
    return calls


class ToyJob(SparkJob):
    """Toy job exercising the template method."""

    job_name = "build_toy_sales"
    pipeline = "daily_sales"
    input_tables = (TEST_DB + ".src_sales",)
    output_tables = (TARGET,)
    input_sources = ("hdfs:/data/synthmart/landing/pos_transactions",)

    def __init__(self, spark, config, run_date, dry_run=False, params=None, behaviour=None):
        self.behaviour = behaviour
        self.post_run_results = []
        super(ToyJob, self).__init__(spark, config, run_date, dry_run=dry_run, params=params)

    def execute(self):
        if self.behaviour is None:
            return {"rows": 3}
        return self.behaviour(self)

    def post_run(self, result):
        self.post_run_results.append(result)
        if self.params.get("explode_post_run"):
            raise RuntimeError("notification failed")


class RequiresParamJob(ToyJob):
    job_name = "build_toy_params"
    required_params = ("feed",)


def _job(job_config, **kwargs):
    return ToyJob(None, job_config, kwargs.pop("run_date", "2024-01-15"), **kwargs)


def _raise(exc):
    def behaviour(job):
        raise exc
    return behaviour


# ---------------------------------------------------------------------------------------------
# construction
# ---------------------------------------------------------------------------------------------
def test_constructor_sets_attributes(job_config, siblings):
    job = _job(job_config, run_date="20240115", dry_run=True, params={"late-window-days": "10"})
    assert job.run_date == datetime.date(2024, 1, 15)
    assert job.run_date_str == "2024-01-15"
    assert job.env == "dev"
    assert job.params == {"late_window_days": "10"}
    assert isinstance(job.paths, FakeHdfsPaths) and job.paths.config is job_config
    assert isinstance(job.sql, SqlRunner) and job.sql.dry_run is True
    assert job.run_id.startswith("build_toy_sales-20240115-")
    assert job.logger.name == "store_analytics.jobs.build_toy_sales"
    assert "build_toy_sales" in repr(job)


def test_constructor_validation(job_config, siblings):
    class Nameless(SparkJob):
        def execute(self):
            return {}
    with pytest.raises(ConfigError):
        Nameless(None, job_config, "2024-01-15")
    with pytest.raises(ConfigError):
        _job(job_config, run_date="2024-02-30")
    defaulted = _job(job_config, run_date=None).run_date
    utc_today = datetime.datetime.now(datetime.timezone.utc).date()
    assert defaulted == utc_today - datetime.timedelta(days=1)


def test_paths_none_without_path_registry(job_config, siblings, monkeypatch):
    monkeypatch.setitem(sys.modules, "store_analytics.common.path_registry", None)
    assert _job(job_config).paths is None


def test_describe_lineage():
    lineage = ToyJob.describe()
    assert lineage["job_name"] == "build_toy_sales"
    assert lineage["output_tables"] == [TARGET]
    assert lineage["input_sources"] == ["hdfs:/data/synthmart/landing/pos_transactions"]
    assert lineage["class"].endswith("test_job_base.ToyJob")


# ---------------------------------------------------------------------------------------------
# template method
# ---------------------------------------------------------------------------------------------
def test_successful_run(job_config, siblings):
    job = _job(job_config)
    job.add_metric("loaded_files", 2)
    result = job.run()
    assert isinstance(result, JobResult)
    assert result.status == STATUS_SUCCESS and result.error is None
    assert result.run_id == job.run_id and job.status == STATUS_SUCCESS and job.result is result
    assert result.metrics["rows"] == 3 and result.metrics["loaded_files"] == 2
    assert "duration_sec" in result.metrics and "code_version" in result.metrics
    assert result.metrics["input_sources"] == ["hdfs:/data/synthmart/landing/pos_transactions"]
    assert result.end_ts >= result.start_ts
    audit_calls = FakeAudit.instances[-1].calls
    assert audit_calls[0][:3] == ("start", "build_toy_sales", "daily_sales")
    assert audit_calls[0][5] == [TARGET] and audit_calls[0][6] == job.run_id
    assert audit_calls[1][:3] == ("finish", job.run_id, STATUS_SUCCESS)
    assert siblings["published"] == []          # metrics disabled in job_config
    assert job.post_run_results == [result]


def test_metrics_published_when_enabled(job_config, siblings):
    config = job_config.with_overrides({"metrics.enabled": True})
    result = _job(config).run()
    assert siblings["published"] == [result]
    siblings["publish_error"] = RuntimeError("graphite down")
    assert _job(config).run().status == STATUS_SUCCESS


def test_execute_returning_none_is_success(job_config, siblings):
    assert _job(job_config, behaviour=lambda job: None).run().status == STATUS_SUCCESS


def test_skipped_and_partial_runs(job_config, siblings):
    skipped = _job(job_config, behaviour=lambda job: job.skip("not a fiscal period end", checked=1)).run()
    assert skipped.status == STATUS_SKIPPED
    assert skipped.metrics["skip_reason"] == "not a fiscal period end" and "status" not in skipped.metrics
    assert FakeAudit.instances[-1].calls[-1][2] == STATUS_SKIPPED
    partial = _job(job_config, behaviour=lambda job: {"status": "partial", "rejected_files": 1}).run()
    assert partial.status == STATUS_PARTIAL and partial.metrics["rejected_files"] == 1


def test_failure_is_captured_and_audited(job_config, siblings):
    job = _job(job_config, behaviour=_raise(ValueError("boom")))
    result = job.run()
    assert result.status == STATUS_FAILED
    assert result.error == "ValueError: boom"
    finish = FakeAudit.instances[-1].calls[-1]
    assert finish[2] == STATUS_FAILED and finish[4] == "ValueError: boom"


@pytest.mark.parametrize("returned, message", [
    (["not", "a", "dict"], "must return a dict"),
    ({"status": "FAILED", "error": "upstream partition empty"}, "upstream partition empty"),
    ({"status": "DONE"}, "unknown status"),
])
def test_invalid_execute_results_fail_the_job(job_config, siblings, returned, message):
    result = _job(job_config, behaviour=lambda job: returned).run()
    assert result.status == STATUS_FAILED and message in result.error


def test_raise_on_failure(job_config, siblings):
    with pytest.raises(JobExecutionError) as excinfo:
        _job(job_config, behaviour=_raise(ValueError("boom"))).run(raise_on_failure=True)
    assert isinstance(excinfo.value.__cause__, ValueError)
    assert excinfo.value.job_name == "build_toy_sales"
    with pytest.raises(DataQualityError):
        _job(job_config, behaviour=_raise(DataQualityError("dup keys", rule_id="DQ_001"))).run(raise_on_failure=True)
    assert _job(job_config).run(raise_on_failure=True).status == STATUS_SUCCESS


def test_required_params_checked_by_pre_checks(job_config, siblings):
    failed = RequiresParamJob(None, job_config, "2024-01-15").run()
    assert failed.status == STATUS_FAILED and "feed" in failed.error
    assert RequiresParamJob(None, job_config, "2024-01-15", params={"feed": "returns"}).run().status == STATUS_SUCCESS


def test_audit_failures(job_config, siblings, monkeypatch):
    job = _job(job_config)
    job.audit.fail_start = True
    assert job.run().status == STATUS_FAILED

    job = _job(job_config)
    job.audit.fail_finish = True
    assert job.run().status == STATUS_SUCCESS

    strict = _job(job_config.with_overrides({"audit.fail_job_on_audit_error": True}))
    strict.audit.fail_finish = True
    result = strict.run()
    assert result.status == STATUS_FAILED and "audit insert failed" in result.error


def test_post_run_errors_are_swallowed(job_config, siblings):
    job = _job(job_config, params={"explode_post_run": "1"})
    assert job.run().status == STATUS_SUCCESS and len(job.post_run_results) == 1


def test_dry_run_marks_metrics_and_skips_publishing(job_config, siblings):
    config = job_config.with_overrides({"metrics.enabled": True})
    result = _job(config, dry_run=True).run()
    assert result.metrics["dry_run"] is True
    assert siblings["published"] == []
    assert FakeAudit.instances[-1].dry_run is True


def test_persisted_frames_are_released(job_config, siblings):
    class Frame(object):
        def __init__(self):
            self.state = []

        def persist(self, level):
            self.state.append(("persist", level))
            return self

        def unpersist(self):
            self.state.append("unpersist")

    frame = Frame()
    result = _job(job_config, behaviour=lambda job: {"cached": job.persist(frame, "MEMORY_ONLY") is frame}).run()
    assert result.metrics["cached"] is True
    assert frame.state == [("persist", "MEMORY_ONLY"), "unpersist"]


# ---------------------------------------------------------------------------------------------
# parameters and helpers
# ---------------------------------------------------------------------------------------------
def test_param_casting(job_config, siblings):
    job = _job(job_config, params={"backfill-gaps": "Yes", "days": " 7 ", "ratio": "0.5", "as_of": "20240110",
                                   "stores": "S0101, S0102,", "flag": "maybe"})
    assert job.param("backfill_gaps", cast=bool) is True
    assert job.param("days", cast=int) == 7
    assert job.param("ratio", cast=float) == 0.5
    assert job.param("as_of", cast=datetime.date) == datetime.date(2024, 1, 10)
    assert job.param("as_of", cast="date") == datetime.date(2024, 1, 10)
    assert job.param("stores", cast=list) == ["S0101", "S0102"]
    assert job.param("missing", 30, cast=int) == 30
    assert job.param("missing") is None
    assert job.param("days") == " 7 "
    with pytest.raises(ConfigError):
        job.param("flag", cast=bool)
    with pytest.raises(ConfigError):
        job.param("stores", cast=int)
    assert job.require_param("days", cast=int) == 7
    with pytest.raises(ConfigError):
        job.require_param("missing")


def test_metric_helpers_and_skip(job_config, siblings):
    job = _job(job_config)
    job.increment_metric("rejects")
    job.increment_metric("rejects", 4)
    assert job.metrics["rejects"] == 5
    assert job.skip("no data", files=0) == {"status": STATUS_SKIPPED, "skip_reason": "no data", "files": 0}


def test_partition_filters(job_config, siblings):
    job = _job(job_config)
    assert job.partition_filter("sale_dt") == "sale_dt = '2024-01-15'"
    assert job.partition_filter("snapshot_dt", datetime.date(2024, 1, 14)) == "snapshot_dt = '2024-01-14'"
    assert job.partition_filter("note", "it's") == "note = 'it\\'s'"
    assert job.partition_range_filter("sale_dt", "2024-01-01", datetime.date(2024, 1, 7)) == \
        "sale_dt BETWEEN '2024-01-01' AND '2024-01-07'"
    assert job._filter_expression({"sale_dt": ["2024-01-15", "2024-01-14"], "channel": "WEB"}) == \
        "sale_dt IN ('2024-01-14', '2024-01-15') AND channel = 'WEB'"
    assert job._filter_expression(("ingest_dt", "2024-01-15")) == "ingest_dt = '2024-01-15'"


def test_default_sql_params(job_config, siblings):
    job = _job(job_config, params={"business_dt": "2024-01-14"})
    params = job.default_sql_params({"extra": 1})
    assert params["run_date"] == "2024-01-15" and params["run_date_compact"] == "20240115"
    assert params["fiscal_period_id"] == "FY2023P12"
    assert params["business_dt"] == "2024-01-14" and params["extra"] == 1
    assert params["run_id"] == job.run_id


def test_exit_codes():
    def result(status):
        return JobResult("j", "r", status, None, None, {}, None)
    assert SparkJob.exit_code(result(STATUS_SUCCESS)) == 0
    assert SparkJob.exit_code(result(STATUS_SKIPPED)) == 0
    assert SparkJob.exit_code(result(STATUS_PARTIAL)) == 0
    assert SparkJob.exit_code(result(STATUS_FAILED)) == 1
    assert SparkJob.exit_code(None) == 1


# ---------------------------------------------------------------------------------------------
# main()
# ---------------------------------------------------------------------------------------------
class MainToyJob(ToyJob):
    """Main toy job: records how main() constructed it."""

    job_name = "build_main_toy"
    spark_profile = "small"
    seen = []

    def execute(self):
        MainToyJob.seen.append(self)
        if self.param("fail", cast=bool):
            raise RuntimeError("requested failure")
        return {"rows": self.param("rows", cast=int)}


@pytest.fixture
def main_env(siblings, monkeypatch):
    state = {"sessions": [], "stopped": [], "logging": []}

    def fake_session(app_name, config=None, profile=None, enable_hive=None, extra_conf=None):
        if state.get("session_error"):
            raise state["session_error"]
        state["sessions"].append((app_name, profile, config.env))
        return "spark-session"

    monkeypatch.setattr(job_base, "get_spark_session", fake_session)
    monkeypatch.setattr(job_base, "stop_spark_session", lambda spark: state["stopped"].append(spark))
    monkeypatch.setattr(job_base, "configure_logging", lambda config, level=None: state["logging"].append(level))
    MainToyJob.seen = []
    return state


def test_main_runs_job_with_cli_arguments(config_dir, main_env):
    code = MainToyJob.main(["--env", "dev", "--config-dir", str(config_dir), "--run-date", "2024-01-15",
                            "--param", "rows=7", "--dry-run", "--log-level", "DEBUG", "--feed", "returns"])
    assert code == 0
    job = MainToyJob.seen[-1]
    assert job.run_date == datetime.date(2024, 1, 15) and job.dry_run is True
    assert job.params["rows"] == "7" and job.params["feed"] == "returns"
    assert job.result.metrics["rows"] == 7
    assert main_env["sessions"] == [("build_main_toy", "small", "dev")]
    assert main_env["stopped"] == ["spark-session"]
    assert main_env["logging"] == ["DEBUG"]


def test_main_profile_flag_and_failures(config_dir, main_env):
    assert MainToyJob.main(["--config-dir", str(config_dir), "--env", "dev", "--spark-profile", "heavy",
                            "--param", "fail=true"]) == 1
    assert main_env["sessions"][-1][1] == "heavy"
    assert main_env["stopped"] == ["spark-session"]
    assert MainToyJob.main(["--config-dir", str(config_dir), "--env", "dev", "--spark-profile", "huge"]) == 2


def test_main_configuration_and_session_errors(config_dir, main_env, tmp_path, capsys):
    assert MainToyJob.main(["--config-dir", str(tmp_path / "nowhere"), "--env", "dev"]) == 2
    assert "configuration error" in capsys.readouterr().err
    main_env["session_error"] = RuntimeError("yarn unavailable")
    assert MainToyJob.main(["--config-dir", str(config_dir), "--env", "dev"]) == 1
    assert main_env["stopped"] == []
    with pytest.raises(SystemExit) as excinfo:
        MainToyJob.main(["--config-dir", str(config_dir), "--start-date", "2024-01-05", "--end-date", "2024-01-01"])
    assert excinfo.value.code == 2


# ---------------------------------------------------------------------------------------------
# Hive I/O on the local SparkSession
# ---------------------------------------------------------------------------------------------
@pytest.fixture
def toy_tables(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS %s" % TEST_DB)
    spark.sql("DROP TABLE IF EXISTS %s" % TARGET)
    spark.sql("CREATE TABLE %s (txn_id STRING, net_amt DOUBLE, tax_amt DOUBLE, store_id STRING, sale_dt STRING) "
              "USING parquet PARTITIONED BY (sale_dt)" % TARGET)
    spark.createDataFrame([("T1", 10.0, 0.7, "S0101", "2024-01-14")],
                          "txn_id string, net_amt double, tax_amt double, store_id string, sale_dt string") \
        .write.insertInto(TARGET)
    yield TARGET
    spark.sql("DROP DATABASE IF EXISTS %s CASCADE" % TEST_DB)


def _spark_job(spark, job_config, **kwargs):
    return ToyJob(spark, job_config, "2024-01-15", **kwargs)


@pytest.mark.spark
def test_write_table_aligns_columns_by_name(spark, job_config, siblings, toy_tables):
    job = _spark_job(spark, job_config)
    frame = spark.createDataFrame([("2024-01-15", "S0102", 25.5, "T2", "ignored")],
                                  "SALE_DT string, store_id string, net_amt double, txn_id string, extra string")
    job.write_table(frame, TARGET)
    rows = {row.txn_id: row for row in spark.table(TARGET).collect()}
    assert set(rows) == {"T1", "T2"}                     # dynamic overwrite kept 2024-01-14
    assert rows["T2"].net_amt == 25.5 and rows["T2"].store_id == "S0102" and rows["T2"].tax_amt is None
    assert rows["T2"].sale_dt == "2024-01-15"
    assert siblings["dynamic"] == [job_config]
    assert job.metrics["rows_written.%s" % TARGET] == 1
    assert siblings["refresh"] == []                    # impala refresh disabled in job_config
    assert job._tables_written == [TARGET]


@pytest.mark.spark
def test_write_table_overwrite_append_and_dry_run(spark, job_config, siblings, toy_tables):
    job = _spark_job(spark, job_config)
    schema = "txn_id string, net_amt double, tax_amt double, store_id string, sale_dt string"
    job.write_table(spark.createDataFrame([("T3", 1.0, 0.1, "S0101", "2024-01-14")], schema), TARGET)
    assert sorted(r.txn_id for r in spark.table(TARGET).collect()) == ["T3"]
    job.write_table(spark.createDataFrame([("T4", 2.0, 0.1, "S0101", "2024-01-14")], schema), TARGET, mode="append")
    assert sorted(r.txn_id for r in spark.table(TARGET).collect()) == ["T3", "T4"]
    dry = _spark_job(spark, job_config, dry_run=True)
    dry.write_table(spark.createDataFrame([("T5", 2.0, 0.1, "S0101", "2024-01-14")], schema), TARGET)
    assert sorted(r.txn_id for r in spark.table(TARGET).collect()) == ["T3", "T4"]
    with pytest.raises(ValueError):
        job.write_table(spark.createDataFrame([], schema), TARGET, mode="merge")


@pytest.mark.spark
def test_write_table_schema_errors(spark, job_config, siblings, toy_tables):
    job = _spark_job(spark, job_config)
    no_partition = spark.createDataFrame([("T9", 1.0)], "txn_id string, net_amt double")
    with pytest.raises(SchemaMismatchError):
        job.write_table(no_partition, TARGET)
    job.strict_write_schema = True
    with pytest.raises(SchemaMismatchError) as excinfo:
        job.write_table(spark.createDataFrame([("T9", "2024-01-15")], "txn_id string, sale_dt string"), TARGET)
    assert "net_amt" in str(excinfo.value)
    with pytest.raises(JobExecutionError):
        job.write_table(no_partition, TEST_DB + ".does_not_exist")


@pytest.mark.spark
def test_write_table_refreshes_impala_when_enabled(spark, job_config, siblings, toy_tables):
    config = job_config.with_overrides({"impala.refresh_after_write": True, "audit.count_rows_on_write": False})
    job = _spark_job(spark, config)
    frame = spark.createDataFrame([("T6", 3.0, 0.2, "S0103", "2024-01-15")],
                                  "txn_id string, net_amt double, tax_amt double, store_id string, sale_dt string")
    job.write_table(frame, TARGET)
    assert siblings["refresh"] == [(TARGET, False)]
    assert job.metrics["impala_refreshes"] == 1
    assert "rows_written.%s" % TARGET not in job.metrics

    siblings["refresh_error"] = RuntimeError("impalad unreachable")
    job.refresh_impala(TARGET)
    assert job.metrics["impala_refresh_failures"] == 1
    strict = _spark_job(spark, config.with_overrides({"impala.fail_on_refresh_error": True}))
    with pytest.raises(RuntimeError):
        strict.refresh_impala(TARGET)


@pytest.mark.spark
def test_read_table_filters_and_partition_checks(spark, job_config, siblings, toy_tables):
    job = _spark_job(spark, job_config)
    frame = job.read_table(TARGET, job.partition_filter("sale_dt", "2024-01-14"), columns=["txn_id", "net_amt"])
    assert frame.columns == ["txn_id", "net_amt"]
    assert [row.txn_id for row in frame.collect()] == ["T1"]
    assert job.read_table(TARGET, {"sale_dt": ["2024-01-14", "2024-01-20"]}).count() == 1
    assert job.read_table(TARGET, ("store_id", "S0999")).count() == 0
    assert job._tables_read == [TARGET]
    assert job.assert_partition_has_data(TARGET, "sale_dt", "2024-01-14") is True
    with pytest.raises(PartitionNotFoundError):
        job.assert_partition_has_data(TARGET, "sale_dt")


@pytest.mark.spark
def test_python_udf_imports_store_analytics_on_workers(spark):
    """Workers must import the package (conftest exports PYTHONPATH / spark.executorEnv.PYTHONPATH)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    from store_analytics.common.date_utils import fiscal_period_id

    period_udf = F.udf(lambda value: fiscal_period_id(value), StringType())
    rows = (spark.createDataFrame([("2024-01-15",), ("2024-02-04",)], "sale_dt string")
            .select(period_udf("sale_dt").alias("period")).orderBy("period").collect())
    assert [row.period for row in rows] == ["FY2023P12", "FY2024P01"]


@pytest.mark.spark
def test_run_end_to_end_with_spark_io(spark, job_config, siblings, toy_tables):
    def behaviour(job):
        source = job.read_table(TARGET, job.partition_filter("sale_dt", "2024-01-14"))
        doubled = source.selectExpr("txn_id", "net_amt * 2 AS net_amt", "store_id", "'2024-01-15' AS sale_dt")
        job.write_table(doubled, TARGET)
        return {"source_rows": source.count()}

    result = _spark_job(spark, job_config, behaviour=behaviour).run()
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["source_rows"] == 1
    assert result.metrics["tables_written"] == [TARGET]
    assert result.metrics["rows_written.%s" % TARGET] == 1
    latest = spark.table(TARGET).where("sale_dt = '2024-01-15'").collect()
    assert [(row.txn_id, row.net_amt) for row in latest] == [("T1", 20.0)]
