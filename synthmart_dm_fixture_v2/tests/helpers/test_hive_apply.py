import os

import hive_apply
from hive_apply import apply_hive


def test_returns_number_of_tables(capsys):
    n = apply_hive(database="SYNTH_MART", tables=["mart_rm_book", "mart_insights_feed"])
    assert n == 2
    out = capsys.readouterr().out
    assert out.count("apply_hive: would register") == 2


def test_no_tables_is_noop(capsys):
    assert apply_hive() == 0
    assert capsys.readouterr().out == ""


def test_dry_run_flag_from_env(monkeypatch, capsys):
    monkeypatch.setenv("DRY_RUN", "0")
    apply_hive(database="SYNTH_CORE", tables=["core_branch_dim"])
    assert "dry_run=False" in capsys.readouterr().out


def test_explicit_dry_run_wins(monkeypatch, capsys):
    monkeypatch.setenv("DRY_RUN", "0")
    apply_hive(database="SYNTH_CORE", tables=["core_branch_dim"], dry_run=True)
    assert "dry_run=True" in capsys.readouterr().out


def test_ddl_dir_is_repo_config_schemas(repo_root):
    assert hive_apply.DDL_DIR == os.path.join(repo_root, "config", "schemas")
    assert os.path.isdir(hive_apply.DDL_DIR)


def test_ddl_files_present():
    files = sorted(os.listdir(hive_apply.DDL_DIR))
    assert any(f.endswith(".yml") for f in files)
    print(files)


def test_custom_ddl_dir_in_message(capsys, tmp_path):
    apply_hive(database="SYNTH_AUDIT", tables=["aud_job_runs"], ddl_dir=str(tmp_path))
    assert str(tmp_path) in capsys.readouterr().out


def test_tables_tuple_accepted(capsys):
    assert apply_hive(database="SYNTH_CORE", tables=("core_branch_dim", "core_household")) == 2


def test_spark_argument_unused():
    # spark is accepted for the old call sites but never touched
    assert apply_hive(spark=object(), database="SYNTH_MART", tables=[]) == 0
