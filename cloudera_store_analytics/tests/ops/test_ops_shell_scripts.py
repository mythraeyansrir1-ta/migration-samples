"""Static and smoke checks of scripts/ (bash syntax, conventions, referenced paths, Python helpers)."""
import importlib.util
import os
import py_compile
import re
import shutil
import subprocess
import sys

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, os.pardir))
SCRIPTS = os.path.join(REPO, "scripts")

EXPECTED_SCRIPTS = [
    "beeline_runner.sh", "deploy_artifacts.sh", "deploy_oozie.sh", "env_setup.sh", "export_reports_sftp.sh",
    "hdfs_landing_housekeeping.sh", "hive_cli_legacy_runner.sh", "impala_refresh.sh", "kinit_service_account.sh",
    "normalize_return_reason.py", "replay_failed_partitions.py", "run_dq_checks.sh", "run_features.sh",
    "run_heavy_backfill.sh", "run_ingestion.sh", "run_maintenance.sh", "run_marts.sh", "run_reports.sh",
    "run_scoring.sh", "run_stage_core.sh", "spark_submit_wrapper.sh", "validate_landing_files.py",
]
SHELL_SCRIPTS = [s for s in EXPECTED_SCRIPTS if s.endswith(".sh")]
PY_SCRIPTS = [s for s in EXPECTED_SCRIPTS if s.endswith(".py")]
REPO_REF_RE = re.compile(r"(?<![\w/$.])((?:scripts|sql|config)/[\w./\-]+\.(?:sh|py|hql|sql|txt|yaml|properties))")
SIBLING_RE = re.compile(r"\$\{SCRIPT_DIR\}/([\w.\-]+\.(?:sh|py))")
BASH = shutil.which("bash")


def load_script(name):
    spec = importlib.util.spec_from_file_location(name[:-3], os.path.join(SCRIPTS, name))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def read(name):
    with open(os.path.join(SCRIPTS, name)) as handle:
        return handle.read()


def test_script_inventory():
    assert sorted(os.listdir(SCRIPTS)) == sorted(EXPECTED_SCRIPTS) or \
        set(EXPECTED_SCRIPTS) <= set(os.listdir(SCRIPTS))


@pytest.mark.skipif(BASH is None, reason="bash not available")
@pytest.mark.parametrize("name", SHELL_SCRIPTS)
def test_bash_syntax(name):
    result = subprocess.run([BASH, "-n", os.path.join(SCRIPTS, name)], stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, universal_newlines=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("name", SHELL_SCRIPTS)
def test_shell_conventions(name):
    text = read(name)
    assert text.startswith("#!/usr/bin/env bash")
    assert "set -euo pipefail" in text
    assert re.search(r"Exit codes?", text)
    if name != "env_setup.sh":
        assert re.search(r"^usage\(\) \{", text, re.M), "%s has no usage()" % name
        assert 'source "' in text and "env_setup.sh" in text
    assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", text), "IP address in %s" % name


@pytest.mark.parametrize("name", EXPECTED_SCRIPTS)
def test_referenced_repo_paths_exist(name):
    text = read(name)
    missing = sorted(ref for ref in set(REPO_REF_RE.findall(text)) if not os.path.exists(os.path.join(REPO, ref)))
    missing += sorted(sib for sib in set(SIBLING_RE.findall(text)) if not os.path.exists(os.path.join(SCRIPTS, sib)))
    assert missing == []


@pytest.mark.parametrize("name", PY_SCRIPTS)
def test_python_scripts_compile(name, tmp_path):
    py_compile.compile(os.path.join(SCRIPTS, name), cfile=str(tmp_path / (name + "c")), doraise=True)
    assert "def main(" in read(name) or "def process(" in read(name)


@pytest.mark.skipif(BASH is None, reason="bash not available")
def test_env_setup_calendar_flags():
    env = dict(os.environ, SA_ENV="dev", PYSPARK_PYTHON=sys.executable, SA_CONFIG_DIR=os.path.join(REPO, "config"),
               SA_LOG_DIR=os.path.join(REPO, ".no_such_dir_for_logs"))
    out = subprocess.check_output([BASH, os.path.join(SCRIPTS, "env_setup.sh"), "calendar-flags", "20240203"],
                                  env=env, universal_newlines=True)
    flags = dict(line.split("=", 1) for line in out.splitlines())
    assert flags["run_date"] == "2024-02-03" and flags["is_week_end"] == "true"
    assert flags["is_period_end"] == "true" and flags["fiscal_period_id"] == "FY2023P12"
    assert flags["week_start_dt"] == "2024-01-28" and flags["period_start_dt"] == "2023-12-31"
    out = subprocess.check_output([BASH, os.path.join(SCRIPTS, "env_setup.sh"), "retention-cutoffs", "2024-02-04"],
                                  env=env, universal_newlines=True)
    cutoffs = dict(line.split("=", 1) for line in out.splitlines())
    assert {"raw_cutoff_dt", "period_cutoff_id", "audit_cutoff_dt", "auto_close_before_dt"} <= set(cutoffs)


@pytest.mark.skipif(BASH is None, reason="bash not available")
def test_usage_errors_exit_2():
    env = dict(os.environ, SA_ENV="dev", PYSPARK_PYTHON=sys.executable)
    for script, args in (("run_stage_core.sh", ["bad;target"]), ("run_maintenance.sh", []),
                         ("run_ingestion.sh", ["pos_headers"]), ("export_reports_sftp.sh", ["--report", "x"])):
        result = subprocess.run([BASH, os.path.join(SCRIPTS, script)] + args, env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
        assert result.returncode == 2, (script, result.stderr)


def test_spark_wrapper_print_only():
    if BASH is None:
        pytest.skip("bash not available")
    env = dict(os.environ, SA_ENV="dev", PYSPARK_PYTHON=sys.executable, SA_CONFIG_DIR=os.path.join(REPO, "config"),
               PYTHONPATH=os.path.join(REPO, "src"))
    out = subprocess.check_output([BASH, os.path.join(SCRIPTS, "spark_submit_wrapper.sh"), "--runner", "run_core_build",
                                   "--job-name", "build_fact_sales", "--print-only", "--", "--run-date", "2024-01-15",
                                   "--step", "fact_sales"], env=env, universal_newlines=True)
    assert "spark2-submit" in out and "python/jobs/run_core_build.py" in out
    assert "spark.synthmart.profile=large" in out and "--step fact_sales" in out


# ---------------------------------------------------------------------------------------
# Python helpers
# ---------------------------------------------------------------------------------------
def test_normalize_return_reason_rules():
    module = load_script("normalize_return_reason.py")
    assert module.classify("DEFECTIVE") == ("DEFECTIVE", "standard")
    assert module.classify("no rcpt") == ("NO_RECEIPT", "alias")
    assert module.classify("Box arrived damaged and torn") == ("DAMAGED", "kw_damaged")
    assert module.classify("arrived late for the party", channel="STORE") == ("CHANGED_MIND", "kw_late_store")
    assert module.classify("\\N", condition_cd="DAMAGED") == ("DAMAGED", "condition")
    assert module.classify("purple") == ("OTHER", "fallback")
    import io
    out, err = io.StringIO(), io.StringIO()
    bad = module.process(io.StringIO("RTN000000001\tWRONG SIZE\tWEB\tNEW\n\\N\tx\n"), out, err)
    assert out.getvalue() == "RTN000000001\tWRONG_SIZE\tstandard\n" and bad == 1


def test_validate_landing_files_on_sample_mirror(capsys):
    module = load_script("validate_landing_files.py")
    sample = os.path.join(REPO, "hdfs_download")
    if not os.path.isdir(os.path.join(sample, "landing")):
        pytest.skip("sample landing files not present")
    code = module.main(["--feed", "pos_transactions", "--run-date", "20240115", "--local-root", sample,
                        "--count-records", "--config-dir", os.path.join(REPO, "config")])
    assert code == 0
    code = module.main(["--feed", "pos_transactions", "--run-date", "2024-01-16", "--local-root", sample,
                        "--config-dir", os.path.join(REPO, "config")])
    assert code == 1
    record = module.parse_control("POS_TXN|2024-01-15|48|9b2c|2024-01-16 01:12:44")
    assert record["record_count"] == 48
    with pytest.raises(ValueError):
        module.parse_control("POS_TXN|2024-01-15|many")


def test_replay_candidates_and_command(monkeypatch):
    module = load_script("replay_failed_partitions.py")
    rows = [
        {"job_name": "build_fact_sales", "run_date": "2024-01-14", "status": "FAILED", "end_ts": "2024-01-15 04:00:00"},
        {"job_name": "build_fact_sales", "run_date": "2024-01-14", "status": "SUCCESS", "end_ts": "2024-01-15 09:00:00"},
        {"job_name": "build_fact_sales", "run_date": "2024-01-15", "status": "FAILED", "end_ts": "2024-01-16 04:00:00"},
        {"job_name": "stage_returns", "run_date": "2024-01-15", "status": "FAILED", "end_ts": "2024-01-16 03:00:00"},
        {"job_name": "build_price_promo_bridge", "run_date": "2024-01-15", "status": "FAILED", "end_ts": "x"},
        {"job_name": "mart_customer_360", "run_date": "2024-01-15", "status": "FAILED", "end_ts": "x"},
    ]
    candidates = module.replay_candidates(rows)
    assert [(r["job_name"], r["run_date"]) for r in candidates] == [("stage_returns", "2024-01-15"),
                                                                     ("build_fact_sales", "2024-01-15")]
    commands = []
    monkeypatch.setattr(module.os, "system", lambda cmd: commands.append(cmd) or 0)
    monkeypatch.setattr(module, "read_audit_rows", lambda start, end, env: rows)
    assert module.main(["--run-dt", "2024-01-16", "--days", "3", "--env", "dev"]) == 0
    assert commands == ["bash scripts/run_stage_core.sh stage_returns 2024-01-15",
                        "bash scripts/run_stage_core.sh build_fact_sales 2024-01-15"]
    assert module.parse_tsv("job_run_log.job_name\tjob_run_log.status\nstage_returns\tNULL\n") == \
        [{"job_name": "stage_returns", "status": None}]
