import subprocess
import pytest
pytest.importorskip("pyspark")  # lakeio.io imports pyspark at module level
from lakeio import io as lio
pytest.importorskip("pyspark")
from lakeio.io import set_data_config


def _boom(*a, **k):
    raise AssertionError("subprocess must not run in DRY_RUN mode")


def test_dry_run_prints_command(monkeypatch, capsys, dry_run):
    monkeypatch.setattr(subprocess, "call", _boom)
    rc = lio.invalidate_impala("SYNTH_MART.mart_insights_feed", environment="dev")
    out = capsys.readouterr().out
    assert rc == 0
    assert out.startswith("DRY_RUN: impala-shell -i ")
    assert "INVALIDATE METADATA" in out
    assert "mart_insights_feed" in out


def test_default_env_is_dry(monkeypatch, capsys):
    # DRY_RUN unset -> still dry (default is "1")
    monkeypatch.delenv("DRY_RUN", raising=False)
    monkeypatch.setattr(subprocess, "call", _boom)
    assert lio.invalidate_impala("x.y") == 0
    assert "DRY_RUN" in capsys.readouterr().out


def test_prod_host_used(monkeypatch, capsys, dry_run):
    monkeypatch.setattr(subprocess, "call", _boom)
    lio.invalidate_impala("x.y", environment="prod")
    out = capsys.readouterr().out
    assert "impala-prod" in out or ".invalid" in out


def test_real_call_when_dry_run_off(monkeypatch):
    # DRY_RUN=0 -> subprocess.call gets the argv list (stubbed here, nothing runs)
    seen = []
    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setattr(lio.subprocess, "call", lambda cmd: seen.append(cmd) or 0)
    assert lio.invalidate_impala("db.tbl", environment="dev") == 0
    assert seen[0][0] == "impala-shell"
    assert seen[0][-1] == "INVALIDATE METADATA db.tbl"


# ------------------------------------------------------------
# moved in from test_set_data_config.py
def test_sets_codec_and_mart_name(fake_spark):
    cfg = set_data_config(fake_spark, environment="dev")
    assert fake_spark.conf.values["spark.sql.parquet.compression.codec"] == "snappy"
    assert fake_spark.conf.values["synthmart.data_mart_name"] == cfg["data_mart_name"]


def test_returns_config_dict(fake_spark):
    cfg = set_data_config(fake_spark, environment="prod")
    assert cfg["environment"] == "prod"
    assert len(fake_spark.conf.values) == 2


# def test_set_data_config_real_session(spark):
#     # changes the codec for every other test in the session, don't
#     set_data_config(spark)
#     assert spark.conf.get("synthmart.data_mart_name") == "SYNTH_MART"
