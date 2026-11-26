import os

from synthmart.common import config


def test_parse_properties_handles_comments_continuations_and_colons():
    props = config.parse_properties("# c\n! c\na=1\nb : two\nc=x \\\n  y\nflag\n")
    assert props == {"a": "1", "b": "two", "c": "x y", "flag": ""}


def test_resolve_placeholders_is_recursive_and_keeps_unknowns():
    mapping = {"root": "/data", "landing": "${root}/landing"}
    assert config.resolve_placeholders("${landing}/accounts", mapping) == "/data/landing/accounts"
    assert config.resolve_placeholders("${unknown}/x", mapping) == "${unknown}/x"


def test_get_env_config_layers_files_and_environment(fixtures_dir):
    cfg_dir = os.path.join(fixtures_dir, "common", "config")
    env = {"SYNTH_HIVE__DB__STAGE": "synth_stage_override", "PATH": "/usr/bin"}
    cfg = config.get_env_config("dev", config_dir=cfg_dir, environ=env)
    assert cfg["queueName"] == "analytics_dev"           # env file wins over job.properties
    assert cfg["appRoot"] == "hdfs://synthns/user/analytics/apps/synthmart"
    assert cfg["impala.host"] == "impala-coordinator.example.invalid:21000"
    assert cfg["hive.db.stage"] == "synth_stage_override"  # SYNTH_ env var wins
    assert cfg["export.root"] == "/data/landing/../curated/exports"
    assert "path" not in cfg


def test_missing_env_file_falls_back_to_base(fixtures_dir):
    cfg = config.get_env_config("prod", config_dir=os.path.join(fixtures_dir, "common", "config"), environ={})
    assert cfg["queueName"] == "analytics"


def test_repo_config_dir_points_inside_repo(repo_root):
    assert os.path.abspath(config.REPO_ROOT) == repo_root
    assert config.CONFIG_DIR == os.path.join(repo_root, "config")
