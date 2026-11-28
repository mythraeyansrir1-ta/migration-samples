"""Unit tests for reporting.report_distribution (recipients, attachments, SFTP batch uploads)."""
import datetime
import subprocess

import pytest

from sa_testkit.fakes import CommandRecorder, FakeAlertManager
from store_analytics.common.exceptions import ConfigError
from store_analytics.reporting.report_base import load_report_spec
from store_analytics.reporting.report_distribution import ReportDistributor
from store_analytics.reporting.report_formatter import ReportDocument, ReportTable


@pytest.fixture
def prod_config(job_config):
    cfg = job_config.with_overrides({})
    cfg.env = "prod"
    return cfg


def _document():
    document = ReportDocument("finance_margin", "Fiscal period margin report", datetime.date(2024, 2, 3))
    document.add_table(ReportTable("by_region", "By region", ["region_cd"], [{"region_cd": "R01"}]))
    return document


def _outputs(tmp_path, sizes=None):
    sizes = sizes or {"xlsx": 10, "csv": 10, "html": 10}
    outputs = {}
    for fmt, size in sizes.items():
        path = tmp_path / ("report.%s" % fmt)
        path.write_bytes(b"x" * size)
        outputs[fmt] = [str(path)]
    return outputs


def test_non_prod_redirects_recipients(job_config):
    distributor = ReportDistributor(job_config, alert_manager=FakeAlertManager())
    spec = load_report_spec(job_config, "finance_margin")
    assert distributor.resolve_recipients(spec) == ["retail-data-eng-dev@synthmart.example"]
    assert distributor.subject_for("Margin") == "[DEV] Margin"


def test_prod_recipients_are_validated(prod_config):
    cfg = prod_config.with_overrides({"reports.finance_margin.recipients": [
        "fpa-team@synthmart.example", "FPA-team@synthmart.example", "not-an-address", "someone@elsewhere.test"]})
    cfg.env = "prod"
    distributor = ReportDistributor(cfg, alert_manager=FakeAlertManager())
    spec = load_report_spec(cfg, "finance_margin")
    assert distributor.resolve_recipients(spec) == ["fpa-team@synthmart.example"]
    assert distributor.subject_for("Margin") == "Margin"


def test_select_attachments_respects_budget(job_config, tmp_path):
    cfg = job_config.with_overrides({"reports.distribution.max_total_attachment_mb": 0.00002})  # ~21 bytes
    distributor = ReportDistributor(cfg)
    chosen = distributor.select_attachments(_outputs(tmp_path))
    assert [p.rsplit(".", 1)[1] for p in chosen] == ["xlsx", "csv"]
    cfg = job_config.with_overrides({"reports.distribution.max_total_attachment_mb": 0.000015})  # ~15 bytes
    assert len(ReportDistributor(cfg).select_attachments(_outputs(tmp_path))) == 1


def test_sftp_batch_and_command(job_config):
    distributor = ReportDistributor(job_config)
    target = distributor.sftp_target("fin-share")
    remote = distributor.remote_dir_for(target, "finance_margin", "2024-02-03")
    assert remote == "/inbound/retail_analytics/finance_margin/20240203"
    batch = distributor.build_sftp_batch(["/tmp/a/margin.xlsx"], remote)
    assert batch.splitlines() == ["-mkdir " + remote, "cd " + remote, 'put "/tmp/a/margin.xlsx" "margin.xlsx.part"',
                                  '-rm "margin.xlsx"', 'rename "margin.xlsx.part" "margin.xlsx"', "bye"]
    cmd = distributor.build_sftp_command(target, "/tmp/batch")
    assert cmd[0] == "/usr/bin/sftp" and cmd[-1] == "svc_synthmart_fin@sftp-fin.synthmart.example"
    assert "BatchMode=yes" in cmd and "-P" in cmd and "-i" in cmd
    with pytest.raises(ValueError):
        distributor.build_sftp_batch(['/tmp/bad"name.csv'], remote)
    with pytest.raises(ConfigError):
        distributor.sftp_target("nowhere")


def test_sftp_target_requires_valid_host(job_config):
    cfg = job_config.with_overrides({"reports.sftp_targets.fin-share.host": "bad host;rm"})
    with pytest.raises(ConfigError):
        ReportDistributor(cfg).sftp_target("fin-share")


def test_sftp_upload_runs_without_shell(job_config, tmp_path, monkeypatch):
    recorder = CommandRecorder().install(monkeypatch)
    distributor = ReportDistributor(job_config)
    files = _outputs(tmp_path, {"csv": 5})["csv"]
    remote = distributor.sftp_upload("merch-share", files, "promo", datetime.date(2024, 1, 13))
    assert remote == ["/drop/store_analytics/promo/report.csv"]
    call = recorder.calls[0]
    assert isinstance(call.args, list) and call.kwargs["shell"] is False
    assert call.args[1] == "-b"


def test_sftp_upload_retries_transient_errors(job_config, tmp_path, monkeypatch):
    recorder = CommandRecorder()
    recorder.add_rule("sftp", returncode=255, stderr="ssh: connect: Connection timed out", times=1)
    recorder.install(monkeypatch)
    monkeypatch.setattr("store_analytics.reporting.report_distribution.time.sleep", lambda s: None)
    distributor = ReportDistributor(job_config)
    distributor.sftp_upload("merch-share", _outputs(tmp_path, {"csv": 5})["csv"], "promo", "2024-01-13")
    assert len(recorder.calls) == 2


def test_sftp_upload_dry_run_does_not_execute(job_config, tmp_path, no_subprocess):
    distributor = ReportDistributor(job_config, dry_run=True)
    remote = distributor.sftp_upload("fin-share", _outputs(tmp_path, {"csv": 5})["csv"], "finance_margin",
                                     "2024-02-03")
    assert remote == ["/inbound/retail_analytics/finance_margin/20240203/report.csv"]


def test_distribute_collects_errors_and_alerts(job_config, tmp_path, monkeypatch):
    CommandRecorder(default_returncode=1, default_stderr="Permission denied (publickey)").install(monkeypatch)
    fake = FakeAlertManager()
    distributor = ReportDistributor(job_config, alert_manager=fake)
    spec = load_report_spec(job_config, "finance_margin")
    result = distributor.distribute(spec, _document(), _outputs(tmp_path), subject="Margin FY2023P12")
    assert result.emailed is True
    assert len(fake.emails[0]["attachments"]) == 2
    assert result.sftp_files == []
    assert result.errors and "fin-share" in result.errors[0]
    assert fake.notifications[-1]["severity"] == "WARN"


def test_sftp_timeout_is_reported(job_config, tmp_path, monkeypatch):
    def boom(*args, **kwargs):
        raise subprocess.TimeoutExpired(args[0], 1)
    monkeypatch.setattr(subprocess, "run", boom)
    monkeypatch.setattr("store_analytics.reporting.report_distribution.time.sleep", lambda s: None)
    distributor = ReportDistributor(job_config, alert_manager=FakeAlertManager())
    spec = load_report_spec(job_config, "promo")
    result = distributor.distribute(spec, _document(), _outputs(tmp_path))
    assert any("timed out" in e for e in result.errors)
