from synthmart.common import table_names as tn
from synthmart.ingestion import ingest_config as cfg


def test_every_source_points_at_catalog_tables():
    for name, source in cfg.SOURCE_CONFIG.items():
        assert source["raw_table"] in tn.ALL_TABLES, name
        assert source["stage_table"] in tn.ALL_TABLES, name
        assert source["key_cols"]


def test_python_staged_sources_are_configured():
    assert set(cfg.PYTHON_STAGED_SOURCES) <= set(cfg.SOURCE_CONFIG)
    assert set(cfg.DAILY_SOURCES) <= set(cfg.SOURCE_CONFIG)


def test_source_for_raw_table_round_trips():
    assert cfg.source_for_raw_table(tn.RAW_TRANSACTIONS) == "transactions"


def test_shell_commands_stay_dry_unless_explicitly_enabled():
    assert cfg.shell_dry_run(False, environ={}) is True
    assert cfg.shell_dry_run(True, environ={"SYNTH_EXECUTE_SHELL": "1"}) is True
    assert cfg.shell_dry_run(False, environ={"SYNTH_EXECUTE_SHELL": "1"}) is False
