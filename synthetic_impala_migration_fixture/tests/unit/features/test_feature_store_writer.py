import re

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.features import feature_store_writer as fsw


def test_scratch_table_name():
    assert fsw.scratch_table("2024-03-31") == "synth_features.tmp_feat_store_wide_20240331"


def test_ctas_selects_every_wide_column():
    sql = fsw.build_ctas_sql("2024-03-31")
    assert sql.startswith("CREATE TABLE synth_features.tmp_feat_store_wide_20240331")
    for col in column_names(tn.FEAT_STORE_WIDE):
        assert re.search(r"\b%s\b" % col, sql), col
    for table in fsw.INPUTS:
        assert table in sql


def test_statement_order():
    stmts = fsw.statements("2024-03-31")
    assert stmts[0].startswith("DROP TABLE IF EXISTS")
    assert stmts[1].startswith("CREATE TABLE")
    assert "PARTITION (feature_date)" in stmts[2]
    assert stmts[-1].endswith("PURGE")
