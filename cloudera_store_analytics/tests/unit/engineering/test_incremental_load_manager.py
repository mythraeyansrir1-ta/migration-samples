"""Tests for engineering.incremental_load_manager (watermarks on a fake HDFS)."""
import datetime
import json

import pytest

from store_analytics.common.exceptions import ConfigError
from store_analytics.common.hdfs_utils import HdfsClient
from store_analytics.engineering.incremental_load_manager import (
    IncrementalLoadManager,
    LoadWindow,
    WatermarkError,
)

D = datetime.date
WATERMARK_DIR = "/data/synthmart/control/watermarks"


@pytest.fixture
def manager(job_config, fake_hdfs):
    return IncrementalLoadManager(job_config, hdfs_client=HdfsClient(job_config))


def test_watermark_path_follows_the_path_registry(manager):
    assert manager.watermark_path("build_fact_sales") == WATERMARK_DIR + "/build_fact_sales.json"
    assert manager.legacy_watermark_path("build_fact_sales") == WATERMARK_DIR + "/build_fact_sales.txt"


def test_no_watermark_means_first_load(manager):
    assert manager.get_watermark("build_fact_sales") is None
    window = manager.compute_load_window("build_fact_sales", D(2024, 1, 15))
    assert window == LoadWindow(D(2024, 1, 15), D(2024, 1, 15))
    assert window.days == 1 and window.partition_values() == ["2024-01-15"]
    first = manager.compute_load_window("build_fact_sales", D(2024, 1, 15), lookback_days=3)
    assert first.start_date == D(2024, 1, 12)


def test_set_and_get_watermark_with_history(manager, fake_hdfs):
    manager.set_watermark("build_fact_sales", "2024-01-13", run_id="r1")
    manager.set_watermark("build_fact_sales", D(2024, 1, 14), run_id="r2")
    stored = json.loads(fake_hdfs.read_file(WATERMARK_DIR + "/build_fact_sales.json"))
    assert stored["watermark"] == "2024-01-14" and stored["run_id"] == "r2"
    assert stored["history"][0]["watermark"] == "2024-01-13" and stored["history"][0]["run_id"] == "r1"
    assert stored["env"] == "dev"
    fresh = IncrementalLoadManager(manager.config, hdfs_client=manager.client)
    assert fresh.get_watermark("build_fact_sales") == D(2024, 1, 14)
    assert fresh.watermark_history("build_fact_sales")[0]["watermark"] == "2024-01-13"


def test_watermark_never_moves_backwards_without_force(manager):
    manager.set_watermark("stage_returns", "2024-01-14")
    with pytest.raises(WatermarkError):
        manager.set_watermark("stage_returns", "2024-01-10")
    assert manager.set_watermark("stage_returns", "2024-01-14") == D(2024, 1, 14)
    manager.reset_watermark("stage_returns", "2024-01-10", reason="replay")
    assert manager.get_watermark("stage_returns") == D(2024, 1, 10)


def test_window_after_watermark_and_up_to_date(manager):
    manager.set_watermark("build_web_sessions", "2024-01-12")
    window = manager.compute_load_window("build_web_sessions", "2024-01-15")
    assert (window.start_date, window.end_date) == (D(2024, 1, 13), D(2024, 1, 15))
    assert window.partition_filter("ingest_dt") == "ingest_dt BETWEEN '2024-01-13' AND '2024-01-15'"
    with_lookback = manager.compute_load_window("build_web_sessions", "2024-01-15", lookback_days=2)
    assert with_lookback.start_date == D(2024, 1, 11)
    manager.set_watermark("build_web_sessions", "2024-01-15")
    done = manager.compute_load_window("build_web_sessions", "2024-01-15")
    assert done.is_empty and done.days == 0 and done.partition_filter("ingest_dt") == "1 = 0"
    assert str(done).startswith("<empty window")


def test_long_backlog_is_clipped(manager):
    manager.set_watermark("build_fact_returns", "2023-12-01")
    latest = manager.compute_load_window("build_fact_returns", "2024-01-15", max_days=7)
    assert (latest.start_date, latest.end_date) == (D(2024, 1, 9), D(2024, 1, 15))
    oldest = manager.compute_load_window("build_fact_returns", "2024-01-15", max_days=7, catch_up="oldest")
    assert (oldest.start_date, oldest.end_date) == (D(2023, 12, 2), D(2023, 12, 8))
    with pytest.raises(ConfigError):
        manager.compute_load_window("build_fact_returns", "2024-01-15", catch_up="sideways")


def test_override_start_and_commit(manager):
    window = manager.compute_load_window("build_fact_sales", "2024-01-15", override_start="2024-01-10")
    assert window.days == 6
    manager.commit_window("build_fact_sales", window, run_id="r9")
    assert manager.get_watermark("build_fact_sales") == D(2024, 1, 15)
    assert manager.commit_window("build_fact_sales", LoadWindow(D(2024, 1, 16), D(2024, 1, 15))) == D(2024, 1, 15)
    assert manager.lag_days("build_fact_sales", "2024-01-17") == 2


def test_legacy_text_watermark_is_read(manager, fake_hdfs):
    fake_hdfs.write_file(WATERMARK_DIR + "/stage_clickstream.txt", "2020-06-30\n")
    assert manager.get_watermark("stage_clickstream") == D(2020, 6, 30)
    manager.set_watermark("stage_clickstream", "2020-07-01")
    assert fake_hdfs.exists(WATERMARK_DIR + "/stage_clickstream.json")


def test_corrupt_watermark_raises_and_status_reports_it(manager, fake_hdfs):
    fake_hdfs.write_file(WATERMARK_DIR + "/build_dim_customer.json", "{not json")
    with pytest.raises(WatermarkError):
        manager.get_watermark("build_dim_customer")
    manager.set_watermark("build_fact_sales", "2024-01-14")
    status = dict((row["job_name"], row) for row in manager.status(["build_fact_sales", "build_dim_customer"],
                                                                    "2024-01-15"))
    assert status["build_fact_sales"]["lag_days"] == 1
    assert "error" in status["build_dim_customer"]


def test_dry_run_does_not_write(job_config, fake_hdfs):
    manager = IncrementalLoadManager(job_config, hdfs_client=HdfsClient(job_config), dry_run=True)
    manager.set_watermark("build_fact_sales", "2024-01-14")
    assert not fake_hdfs.exists(WATERMARK_DIR + "/build_fact_sales.json")
    assert manager.clear_watermark("build_fact_sales") is False


def test_clear_watermark(manager, fake_hdfs):
    manager.set_watermark("build_fact_sales", "2024-01-14")
    assert manager.clear_watermark("build_fact_sales") is True
    assert manager.get_watermark("build_fact_sales") is None
