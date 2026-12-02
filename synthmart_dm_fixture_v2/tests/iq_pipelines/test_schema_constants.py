import pytest
pytest.importorskip("pyspark")
from pyspark.sql.types import IntegerType
from synthmart.iq_pipelines import schema_constants as sc
from synthmart.iq_pipelines.schema_constants import iq_target, IQ_TABLE_MAP, MART_RM_BOOK


def _table_constants():
    return {k: v for k, v in vars(sc).items()
            if k.startswith(("MART_", "AUD_")) and isinstance(v, str)}


def test_constant_names_match_tables():
    # MART_RM_BOOK -> SYNTH_MART.mart_rm_book
    for name, qualified in _table_constants().items():
        db, tbl = qualified.split(".")
        assert db in (sc.DATA_MART_NAME, sc.AUDIT_DB_NAME), name
        assert tbl.upper() == name


def test_constants_exist_in_catalog():
    from lakeio.get_schema import load_catalog
    cat = load_catalog()
    missing = sorted(q for q in _table_constants().values() if q.upper() not in cat)
    assert missing == []


def test_defaults():
    assert sc.DATA_MART_NAME == "SYNTH_MART"
    assert sc.DEFAULT_RUN_DATE[:4] + sc.DEFAULT_RUN_DATE[5:7] == sc.DEFAULT_PERIOD
    assert sc.HOME_PATH == "/home/workbench"


def test_iq_table_map_targets():
    for hive_tbl, (iq_tbl, proc) in sc.IQ_TABLE_MAP.items():
        assert iq_tbl.startswith("IQ_")
        assert proc == "usp_" + iq_tbl + "_Merge", hive_tbl


def test_iq_table_map_unique_targets():
    targets = [v[0] for v in sc.IQ_TABLE_MAP.values()]
    assert len(targets) == len(set(targets))


def test_load_order_covers_everything():
    targets = {v[0] for v in sc.IQ_TABLE_MAP.values()} | {sc.IQ_CUSTOMER_360[0], sc.IQ_DAILY_BALANCES[0]}
    assert set(sc.IQ_LOAD_ORDER) == targets
    assert len(sc.IQ_LOAD_ORDER) == len(set(sc.IQ_LOAD_ORDER))


def test_penetration_schema_types():
    f = {x.name: x.dataType for x in sc.IQ_PENETRATION_SCHEMA.fields}
    assert f["cust_cnt"] == IntegerType()
    assert sc.IQ_PENETRATION_SCHEMA.fieldNames() == sc.IQ_PENETRATION_COLS


def test_attrition_schema_cust_id_not_null():
    f = sc.IQ_ATTRITION_SCHEMA["cust_id"]
    assert f.nullable is False


def test_keys_reference_columns():
    cols = {
        "IQ_CustomerSummary": sc.IQ_CUSTOMER_SUMMARY_COLS,
        "IQ_RMBook": sc.IQ_RM_BOOK_COLS,
        "IQ_PortfolioSnapshot": sc.IQ_PORTFOLIO_SNAPSHOT_COLS,
        "IQ_NextBestSolution": sc.IQ_NBS_COLS,
        "IQ_DepositTrends": sc.IQ_DEPOSIT_TRENDS_COLS,
        "IQ_Customer360": sc.IQ_C360_COLS,
        "IQ_DailyBalances": sc.IQ_DAILY_BAL_COLS,
    }
    for tbl, keys in sc.IQ_KEYS.items():
        assert set(keys) <= set(cols[tbl]), tbl


def test_decimals():
    for col, (p, s) in sc.IQ_DECIMALS.items():
        assert p > s >= 0, col


def test_thresholds():
    assert 0 < sc.MAX_NULL_RATE < 1
    assert 0 < sc.ROW_COUNT_TOLERANCE < 1
    assert sc.MIN_ROWS["IQ_CustomerSummary"] >= sc.MIN_ROWS["IQ_PortfolioSnapshot"]


# ------------------------------------------------------------
# moved in from test_iq_target.py
def test_rm_book_target():
    assert iq_target("SYNTH_MART.mart_rm_book") == ("IQ_RMBook", "usp_IQ_RMBook_Merge")


def test_constant_and_literal_agree():
    assert iq_target(MART_RM_BOOK) == IQ_TABLE_MAP[MART_RM_BOOK]


def test_unknown_table():
    with pytest.raises(KeyError):
        iq_target("not.a_table")


def test_case_sensitive():
    # keys are stored exactly as the constants, lower case table names
    with pytest.raises(KeyError):
        iq_target(MART_RM_BOOK.upper())


# ------------------------------------------------------------
def test_portfolio_schema_matches_cols():
    assert sc.IQ_PORTFOLIO_SNAPSHOT_SCHEMA.fieldNames() == sc.IQ_PORTFOLIO_SNAPSHOT_COLS


def test_attrition_schema_matches_cols():
    assert sc.IQ_ATTRITION_SCHEMA.fieldNames() == sc.IQ_ATTRITION_COLS


def test_decimal_columns_used_somewhere():
    all_cols = set()
    for name, cols in vars(sc).items():
        if name.startswith("IQ_") and name.endswith("_COLS"):
            all_cols.update(cols)
    assert set(sc.IQ_DECIMALS) <= all_cols


def test_min_rows_tables_are_iq_targets():
    targets = {v[0] for v in sc.IQ_TABLE_MAP.values()} | {sc.IQ_CUSTOMER_360[0], sc.IQ_DAILY_BALANCES[0]}
    assert set(sc.MIN_ROWS) <= targets
    assert set(sc.IQ_KEYS) <= targets


def test_procs_follow_naming():
    for _, proc in list(sc.IQ_TABLE_MAP.values()) + [sc.IQ_CUSTOMER_360, sc.IQ_DAILY_BALANCES]:
        assert proc.startswith("usp_IQ_") and proc.endswith("_Merge")


def test_insights_priority_schema_names():
    assert sc.IQ_INSIGHTS_PRIORITY_SCHEMA.fieldNames() == ["insight_type", "priority", "created_dt"]


def test_every_mart_constant_is_mapped():
    # every SYNTH_MART constant has an IQ target (audit tables are optional)
    marts = [v for k, v in vars(sc).items() if k.startswith("MART_") and isinstance(v, str)]
    unmapped = sorted(m for m in marts if m not in sc.IQ_TABLE_MAP)
    assert unmapped == []
