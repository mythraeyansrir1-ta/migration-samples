"""Tests for store_analytics.common.metrics_publisher with the Graphite socket mocked."""
import datetime
import socket
from collections import namedtuple
from decimal import Decimal

import pytest

from store_analytics.common import metrics_publisher as mp
from store_analytics.common.metrics_publisher import MetricsPublisher, format_line, publish_job_result

JobResult = namedtuple("JobResult", "job_name run_id status start_ts end_ts metrics error")

ENABLED = {"metrics": {"enabled": True, "graphite_host": "graphite.synthmart.example", "graphite_port": 2003,
                       "prefix": "synthmart.store_analytics"}}
TS = datetime.datetime(2024, 1, 16, 2, 30, 0)
TS_EPOCH = 1705372200


class FakeSocket(object):
    def __init__(self):
        self.sent = []
        self.closed = False

    def sendall(self, payload):
        self.sent.append(payload)

    def close(self):
        self.closed = True


class EnvConfig(dict):
    """dict-based config with an ``env`` attribute like JobConfig."""

    def __init__(self, data, env):
        super(EnvConfig, self).__init__(data)
        self.env = env


@pytest.fixture
def graphite(monkeypatch):
    state = {"connections": [], "sockets": [], "error": None}

    def fake_create_connection(address, timeout=None):
        state["connections"].append((address, timeout))
        if state["error"]:
            raise state["error"]
        sock = FakeSocket()
        state["sockets"].append(sock)
        return sock

    monkeypatch.setattr(mp.socket, "create_connection", fake_create_connection)
    return state


def _payload(state):
    return b"".join(b"".join(s.sent) for s in state["sockets"]).decode("utf-8")


def test_format_line_variants():
    assert format_line("synthmart.jobs.x.rows", 48, TS_EPOCH) == "synthmart.jobs.x.rows 48 1705372200\n"
    assert format_line("a.b", 12.5, TS) == "a.b 12.5 1705372200\n"
    assert format_line("a.b", 3.0, TS) == "a.b 3 1705372200\n"
    assert format_line("a.b", True, TS) == "a.b 1 1705372200\n"
    assert format_line("a.b", Decimal("31.2500"), TS) == "a.b 31.25 1705372200\n"
    assert format_line("a.b", 0.1234567, TS) == "a.b 0.123457 1705372200\n"
    aware = datetime.datetime(2024, 1, 16, 2, 30, tzinfo=datetime.timezone.utc)
    assert format_line("a.b", 1, aware).endswith(" 1705372200\n")
    assert format_line("a.b", 1, datetime.date(2024, 1, 16)).endswith(" 1705363200\n")


def test_format_line_sanitizes_names_and_rejects_bad_values():
    assert format_line("jobs.ingest pos/txn..rows:loaded", 1, TS_EPOCH).startswith("jobs.ingest_pos_txn.rows_loaded ")
    with pytest.raises(ValueError):
        format_line("a.b", float("nan"), TS_EPOCH)
    with pytest.raises(ValueError):
        format_line("...", 1, TS_EPOCH)


def test_disabled_publisher_never_connects(graphite):
    publisher = MetricsPublisher({"metrics": {"enabled": False}})
    publisher.gauge("jobs.x.rows", 10)
    assert publisher.flush() == 0
    assert graphite["connections"] == []
    assert MetricsPublisher().enabled is False


def test_flush_sends_buffered_lines_in_one_connection(graphite):
    publisher = MetricsPublisher(ENABLED)
    publisher.gauge("jobs.stage_pos_transactions.rows_written", 48, TS)
    publisher.timing("jobs.stage_pos_transactions.write", 12.75)
    publisher.counter("jobs.stage_pos_transactions.rejects")
    publisher.counter("jobs.stage_pos_transactions.rejects", 2)
    assert publisher.flush() == 3
    assert graphite["connections"] == [(("graphite.synthmart.example", 2003), 5.0)]
    payload = _payload(graphite)
    assert "synthmart.store_analytics.jobs.stage_pos_transactions.rows_written 48 1705372200\n" in payload
    assert "synthmart.store_analytics.jobs.stage_pos_transactions.write.seconds 12.75 " in payload
    assert "synthmart.store_analytics.jobs.stage_pos_transactions.rejects 3 " in payload
    assert graphite["sockets"][0].closed is True
    assert publisher.flush() == 0  # buffer drained


def test_env_is_part_of_the_prefix(graphite):
    publisher = MetricsPublisher(EnvConfig(ENABLED, "prod"))
    publisher.gauge("jobs.x.rows", 1, TS)
    publisher.flush()
    assert _payload(graphite).startswith("synthmart.store_analytics.prod.jobs.x.rows 1 ")


def test_non_numeric_gauges_are_skipped_and_counters_validated(graphite):
    publisher = MetricsPublisher(ENABLED)
    publisher.gauge("jobs.x.status", "SUCCESS")
    publisher.gauge("jobs.x.score", float("inf"))
    assert publisher.pending() == []
    with pytest.raises(ValueError):
        publisher.counter("jobs.x.rows", "many")


def test_socket_errors_are_swallowed(graphite, caplog):
    graphite["error"] = socket.timeout("timed out")
    publisher = MetricsPublisher(ENABLED)
    publisher.gauge("jobs.x.rows", 1)
    assert publisher.flush() == 0
    assert "Could not publish 1 metric" in caplog.text
    graphite["error"] = ConnectionRefusedError("refused")
    publisher.gauge("jobs.x.rows", 1)
    assert publisher.flush() == 0


def test_dry_run_logs_instead_of_sending(graphite, caplog):
    import logging

    publisher = MetricsPublisher(ENABLED, dry_run=True)
    publisher.gauge("jobs.x.rows", 7, TS)
    with caplog.at_level(logging.INFO, logger="store_analytics.common.metrics_publisher"):
        assert publisher.flush() == 1
    assert graphite["connections"] == []
    assert "jobs.x.rows 7 1705372200" in caplog.text


def test_large_batches_are_chunked(graphite, monkeypatch):
    monkeypatch.setattr(mp, "MAX_LINES_PER_SEND", 10)
    publisher = MetricsPublisher(ENABLED)
    for i in range(25):
        publisher.gauge("jobs.x.partition_%02d" % i, i, TS)
    assert publisher.flush() == 25
    assert len(graphite["sockets"][0].sent) == 3


def test_publish_job_result(graphite):
    result = JobResult("build_fact_sales", "build_fact_sales-20240115-abc", "SUCCESS",
                       datetime.datetime(2024, 1, 16, 2, 0, 0), TS,
                       {"rows_written": 1520, "late_partitions": 2, "status": "SUCCESS", "output_table": "x",
                        "reject_pct": 0.25, "fx_missing": False}, None)
    sent = publish_job_result(result, config=ENABLED)
    payload = _payload(graphite)
    assert sent == 7
    assert "jobs.build_fact_sales.duration_seconds 1800 1705372200\n" in payload
    assert "jobs.build_fact_sales.status.success 1 " in payload
    assert "jobs.build_fact_sales.success 1 " in payload
    assert "jobs.build_fact_sales.metrics.rows_written 1520 " in payload
    assert "jobs.build_fact_sales.metrics.reject_pct 0.25 " in payload
    assert "jobs.build_fact_sales.metrics.fx_missing 0 " in payload
    assert "output_table" not in payload


def test_publish_failed_job_and_dict_result(graphite):
    sent = publish_job_result({"job_name": "ingest_pos_transactions", "status": "FAILED",
                               "start_ts": TS, "end_ts": None, "metrics": None}, config=ENABLED)
    payload = _payload(graphite)
    assert sent == 2
    assert "jobs.ingest_pos_transactions.status.failed 1 " in payload
    assert "jobs.ingest_pos_transactions.success 0 " in payload


def test_publish_job_result_disabled_or_broken_never_raises(graphite, monkeypatch):
    result = JobResult("x", "r", "SUCCESS", TS, TS, {}, None)
    assert publish_job_result(result, config=None) == 0
    assert graphite["connections"] == []

    def broken(*args, **kwargs):
        raise RuntimeError("unexpected")

    monkeypatch.setattr(mp.MetricsPublisher, "flush", broken)
    assert publish_job_result(result, config=ENABLED) == 0
