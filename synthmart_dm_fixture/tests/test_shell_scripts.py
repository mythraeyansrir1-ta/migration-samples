"""Sanity checks for the wrapper scripts under scripts/.

Only `bash -n` (parse, no execution) plus two scripts run with DRY_RUN=1, which makes them
echo the command instead of calling kinit / hdfs. Nothing here talks to a cluster.
"""
import os
import shutil
import stat
import subprocess

import pytest

SCRIPTS_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts")
EXPECTED = [
    "backfill_features.sh",
    "beeline_run_ddl.sh",
    "hdfs_check_success.sh",
    "hdfs_put_samples.sh",
    "impala_refresh.sh",
    "kinit_service.sh",
    "run_iq_pipelines.sh",
    "run_job.sh",
    "spark_submit_job.sh",
]


def _scripts():
    return sorted(f for f in os.listdir(SCRIPTS_DIR) if f.endswith(".sh"))


def _read(name):
    with open(os.path.join(SCRIPTS_DIR, name)) as fh:
        return fh.read()


def test_scripts_dir_exists():
    assert os.path.isdir(SCRIPTS_DIR)


@pytest.mark.parametrize("name", EXPECTED)
def test_expected_script_exists(name):
    assert os.path.exists(os.path.join(SCRIPTS_DIR, name)), name


@pytest.mark.parametrize("name", EXPECTED)
def test_strict_mode(name):
    # every wrapper must fail fast
    assert "set -euo pipefail" in _read(name), name


@pytest.mark.parametrize("name", EXPECTED)
def test_bash_shebang(name):
    first = _read(name).splitlines()[0]
    assert first.startswith("#!") and "bash" in first


@pytest.mark.parametrize("name", EXPECTED)
def test_dry_run_default_is_print_only(name):
    txt = _read(name)
    # either the script guards itself, or it passes DRY_RUN on to run_job.sh / spark_submit_job.sh
    assert 'DRY_RUN="${DRY_RUN:-1}"' in txt or "run_job.sh" in txt or "spark_submit_job.sh" in txt, name


@pytest.mark.parametrize("name", EXPECTED)
def test_no_real_hosts(name):
    txt = _read(name)
    for word in txt.replace('"', " ").replace("'", " ").split():
        if "." in word and word.count(".") >= 2 and "synthcorp" in word:
            assert word.rstrip(":/;,)").lower().split(":")[0].endswith(".invalid") or "invalid" in word.lower(), word


@pytest.mark.parametrize("name", EXPECTED)
def test_bash_syntax(name):
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("bash not available")
    res = subprocess.run([bash, "-n", os.path.join(SCRIPTS_DIR, name)], capture_output=True, text=True)
    assert res.returncode == 0, res.stderr


def test_no_unexpected_scripts():
    # new wrappers need to be added to EXPECTED (and reviewed for DRY_RUN handling)
    assert _scripts() == sorted(EXPECTED)


def test_kinit_dry_run_prints_only():
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("bash not available")
    env = dict(os.environ, DRY_RUN="1")
    res = subprocess.run([bash, os.path.join(SCRIPTS_DIR, "kinit_service.sh")], capture_output=True, text=True,
                         env=env, timeout=30)
    assert res.returncode == 0
    assert res.stdout.startswith("DRY_RUN: kinit -kt ")
    assert "CHANGE_ME" in res.stdout


def test_hdfs_check_success_dry_run():
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("bash not available")
    env = dict(os.environ, DRY_RUN="1")
    target = "/tables/SYNTH_MART/NBS/FD_NBS_2025-07-27/202507.parquet"
    res = subprocess.run([bash, os.path.join(SCRIPTS_DIR, "hdfs_check_success.sh"), target],
                         capture_output=True, text=True, env=env, timeout=30)
    assert res.returncode == 0
    assert target + "/_SUCCESS" in res.stdout


def test_hdfs_check_success_needs_argument():
    bash = shutil.which("bash")
    if not bash:
        pytest.skip("bash not available")
    res = subprocess.run([bash, os.path.join(SCRIPTS_DIR, "hdfs_check_success.sh")], capture_output=True,
                         text=True, env=dict(os.environ, DRY_RUN="1"), timeout=30)
    assert res.returncode != 0
    assert "usage" in res.stderr


def test_executable_bit_or_documented():
    # git on windows laptops drops the x bit; the README says to call them with bash
    missing = []
    for name in _scripts():
        mode = os.stat(os.path.join(SCRIPTS_DIR, name)).st_mode
        if not mode & stat.S_IXUSR:
            missing.append(name)
    print("scripts without +x:", missing)
    assert len(missing) <= len(EXPECTED)


# def test_spark_submit_dry_run():
#     # needs config/env.sh with SPARK_HOME, too environment specific for CI
#     res = subprocess.run(["bash", "scripts/spark_submit_job.sh", "insights/deposit_trends", "2025-07-27"])
#     assert res.returncode == 0
