"""Tests for store_analytics.common.logging_utils."""
import logging
import threading
import time

import pytest

from store_analytics.common import logging_utils as lu


@pytest.fixture
def restore_logging():
    """Snapshot global logging state touched by configure_logging and restore it afterwards."""
    root = logging.getLogger()
    package = logging.getLogger(lu.PACKAGE_LOGGER)
    saved = {
        "root_handlers": list(root.handlers),
        "root_level": root.level,
        "package_level": package.level,
        "package_handlers": list(package.handlers),
        "package_propagate": package.propagate,
        "configured_with": lu._configured_with,
    }
    lu._configured_with = None
    yield
    for handler in list(root.handlers):
        if handler not in saved["root_handlers"]:
            root.removeHandler(handler)
    for handler in saved["root_handlers"]:
        if handler not in root.handlers:
            root.addHandler(handler)
    root.setLevel(saved["root_level"])
    package.setLevel(saved["package_level"])
    package.handlers[:] = saved["package_handlers"]
    package.propagate = saved["package_propagate"]
    logging.captureWarnings(False)
    lu._configured_with = saved["configured_with"]


def _has_context_filter(handler):
    return any(isinstance(f, lu.JobContextFilter) for f in handler.filters)


# ---------------------------------------------------------------------------------------------
# configure_logging
# ---------------------------------------------------------------------------------------------
def test_configure_logging_applies_repo_yaml(job_config, restore_logging):
    used = lu.configure_logging(job_config)
    assert used.endswith("logging.yaml")
    root = logging.getLogger()
    assert any(_has_context_filter(handler) for handler in root.handlers)
    assert logging.getLogger("store_analytics").level == logging.INFO
    assert logging.getLogger("store_analytics").propagate is True
    assert logging.getLogger("py4j").level >= logging.WARNING


def test_configure_logging_level_override(job_config, restore_logging):
    lu.configure_logging(job_config, level="debug")
    assert logging.getLogger("store_analytics").level == logging.DEBUG
    assert all(handler.level <= logging.DEBUG for handler in logging.getLogger().handlers)


def test_configure_logging_env_level(job_config, restore_logging, monkeypatch):
    monkeypatch.setenv("SA_LOG_LEVEL", "WARN")
    lu.configure_logging(job_config)
    assert logging.getLogger("store_analytics").level == logging.WARNING


def test_configure_logging_is_idempotent(job_config, restore_logging):
    first = lu.configure_logging(job_config)
    handler_count = len(logging.getLogger().handlers)
    assert lu.configure_logging(job_config) == first
    assert len(logging.getLogger().handlers) == handler_count


def test_configure_logging_falls_back_when_file_missing(job_config, restore_logging, tmp_path):
    config = job_config.with_overrides({"logging.config_file": str(tmp_path / "missing.yaml")})
    assert lu.configure_logging(config, force=True) == "basic"
    fallback = [h for h in logging.getLogger().handlers if getattr(h, "_sa_fallback", False)]
    assert len(fallback) == 1
    assert _has_context_filter(fallback[0])
    # a second fallback does not stack handlers
    lu.configure_logging(config, force=True)
    assert len([h for h in logging.getLogger().handlers if getattr(h, "_sa_fallback", False)]) == 1


def test_configure_logging_falls_back_when_file_invalid(job_config, restore_logging, tmp_path):
    broken = tmp_path / "logging.yaml"
    broken.write_text("version: 1\nhandlers:\n  bad:\n    class: no.such.HandlerClass\nroot:\n  handlers: [bad]\n")
    config = job_config.with_overrides({"logging.config_file": str(broken)})
    assert lu.configure_logging(config, force=True) == "basic"


def test_configure_logging_rejects_unknown_level(job_config, restore_logging):
    with pytest.raises(ValueError):
        lu.configure_logging(job_config, level="LOUD")


def test_logging_config_path_resolution(job_config, tmp_path):
    assert lu.logging_config_path(job_config).endswith("config/logging/logging.yaml")
    assert lu.logging_config_path({"logging": {"config_file": str(tmp_path / "x.yaml")}}) == str(tmp_path / "x.yaml")


# ---------------------------------------------------------------------------------------------
# job context
# ---------------------------------------------------------------------------------------------
def test_job_log_context_binds_fields(caplog):
    logger = logging.getLogger("store_analytics.tests.context")
    with caplog.at_level(logging.INFO):
        with lu.JobLogContext("build_toy", "run-1", pipeline="daily_sales"):
            logger.info("inside")
            assert lu.current_context()["pipeline"] == "daily_sales"
        logger.info("outside")
    inside, outside = caplog.records[-2], caplog.records[-1]
    assert (inside.job_name, inside.run_id) == ("build_toy", "run-1")
    assert (outside.job_name, outside.run_id) == ("-", "-")


def test_job_log_context_nesting_restores_outer_context():
    with lu.JobLogContext("outer", "r1"):
        with lu.JobLogContext("inner", "r2"):
            assert lu.current_context()["job_name"] == "inner"
        assert lu.current_context()["job_name"] == "outer"
    assert lu.current_context() == {}


def test_job_log_context_is_thread_local():
    seen = {}

    def worker():
        seen["context"] = lu.current_context()

    with lu.JobLogContext("main_job", "r1"):
        thread = threading.Thread(target=worker)
        thread.start()
        thread.join()
    assert seen["context"] == {}


def test_adapter_and_filter():
    context = lu.JobLogContext("adapted", "r9", step="dim_store")
    adapter = context.adapter(logging.getLogger("store_analytics.tests.adapter"))
    assert isinstance(adapter, logging.LoggerAdapter)
    assert adapter.extra["job_name"] == "adapted"
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
    for field in ("job_name", "run_id"):
        if hasattr(record, field):
            delattr(record, field)
    assert lu.JobContextFilter().filter(record) is True
    assert record.job_name == "-" and record.run_id == "-"
    with context:
        fresh = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
        fresh.job_name = None
        lu.JobContextFilter().filter(fresh)
        assert fresh.job_name == "adapted"
        assert fresh.step == "dim_store"


# ---------------------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------------------
def test_get_logger_naming():
    assert lu.get_logger("store_analytics.jobs.x").name == "store_analytics.jobs.x"
    assert lu.get_logger("helpers").name == "store_analytics.helpers"
    assert lu.get_logger("py4j.java_gateway").name == "py4j.java_gateway"
    assert lu.get_logger("").name == "store_analytics"


class _Recorder(object):
    def __init__(self, fail=False):
        self.levels = []
        self.fail = fail

    def setLogLevel(self, level):  # noqa: N802 - mirrors the SparkContext API
        if self.fail:
            raise RuntimeError("gateway closed")
        self.levels.append(level)


class _FakeSession(object):
    def __init__(self, context):
        self.sparkContext = context


def test_set_spark_log_level():
    context = _Recorder()
    assert lu.set_spark_log_level(_FakeSession(context), "warning") == "WARN"
    assert lu.set_spark_log_level(context, "error") == "ERROR"
    assert context.levels == ["WARN", "ERROR"]
    assert lu.set_spark_log_level(_Recorder(fail=True), "INFO") is None
    with pytest.raises(ValueError):
        lu.set_spark_log_level(context, "chatty")


class _FakeFrame(object):
    columns = ["a", "b", "c"]

    def __init__(self, rows=5, allow_count=True, broken=False):
        self._rows = rows
        self._allow_count = allow_count
        self._broken = broken

        class _Rdd(object):
            @staticmethod
            def getNumPartitions():  # noqa: N802
                return 4
        self.rdd = _Rdd()

        class _Schema(object):
            @staticmethod
            def simpleString():  # noqa: N802
                return "struct<a:int,b:string,c:double>"
        self.schema = _Schema()

    def count(self):
        if not self._allow_count:
            raise AssertionError("count() must not be called")
        if self._broken:
            raise RuntimeError("executor lost")
        return self._rows


def test_log_dataframe_stats(caplog):
    logger = logging.getLogger("store_analytics.tests.stats")
    with caplog.at_level(logging.DEBUG, logger="store_analytics.tests.stats"):
        stats = lu.log_dataframe_stats(logger, _FakeFrame(allow_count=False), "stg rows")
        assert stats == {"label": "stg rows", "columns": 3, "rows": None, "partitions": None}
        stats = lu.log_dataframe_stats(logger, _FakeFrame(rows=7), "stg rows", count=True)
        assert stats["rows"] == 7 and stats["partitions"] == 4
        broken = lu.log_dataframe_stats(logger, _FakeFrame(broken=True), "broken", count=True)
        assert broken["rows"] is None
    messages = [record.getMessage() for record in caplog.records]
    assert "stg rows: 7 rows, 3 columns, 4 partitions" in messages
    assert any("schema: struct<a:int" in message for message in messages)
    assert any("Could not collect statistics for broken" in message for message in messages)


@pytest.mark.parametrize("seconds, expected", [
    (None, "n/a"), (0, "0.0s"), (42.17, "42.2s"), (61, "1m 01s"), (3725.4, "1h 02m 05s"), (90000, "25h 00m 00s"),
])
def test_format_duration(seconds, expected):
    assert lu.format_duration(seconds) == expected


def test_timer_context_manager_logs_elapsed(caplog):
    logger = logging.getLogger("store_analytics.tests.timer")
    with caplog.at_level(logging.INFO, logger="store_analytics.tests.timer"):
        with lu.Timer("load stage", logger) as timer:
            assert timer.running
            time.sleep(0.02)
    assert not timer.running
    assert timer.elapsed >= 0.02
    frozen = timer.elapsed
    time.sleep(0.01)
    assert timer.elapsed == frozen
    assert timer.stop() == frozen
    assert caplog.records[-1].getMessage().startswith("load stage took ")


def test_timer_reports_failure_and_requires_start(caplog):
    logger = logging.getLogger("store_analytics.tests.timer")
    with caplog.at_level(logging.INFO, logger="store_analytics.tests.timer"):
        with pytest.raises(KeyError):
            with lu.Timer("write fact", logger):
                raise KeyError("x")
    assert "write fact failed after" in caplog.records[-1].getMessage()
    assert lu.Timer().elapsed == 0.0
    with pytest.raises(RuntimeError):
        lu.Timer().stop()


def test_log_banner(caplog):
    logger = logging.getLogger("store_analytics.tests.banner")
    with caplog.at_level(logging.INFO, logger="store_analytics.tests.banner"):
        lu.log_banner(logger, "START build_toy", run_date="2024-01-15", env="dev")
    messages = [record.getMessage() for record in caplog.records]
    assert messages[1] == "START build_toy"
    assert messages[2].strip().startswith("env:")
    assert messages[0] == messages[-1] == "=" * 78
