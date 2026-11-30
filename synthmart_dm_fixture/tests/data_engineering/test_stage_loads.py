import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import stage_loads as sl


@pytest.mark.parametrize(
    "d,expected",
    [
        ("2025-07-31", True),
        ("2025-07-27", False),
        ("2024-02-29", True),
        ("2025-02-28", True),
        ("2024-02-28", False),
        ("2025-12-31", True),
    ],
)
def test_is_month_end(d, expected):
    assert sl._is_month_end(d) is expected


class _Frame(object):
    def __init__(self, cols):
        self.columns = cols


def test_check_stage_columns_ok():
    frames = {t: _Frame(list(cols)) for t, cols in sl.EXPECTED_COLS.items()}
    assert sl.check_stage_columns(frames) == {}


def test_check_stage_columns_missing():
    tbl = sorted(sl.EXPECTED_COLS)[0]
    cols = list(sl.EXPECTED_COLS[tbl])
    frames = {tbl: _Frame(cols[1:])}
    assert sl.check_stage_columns(frames) == {tbl: [cols[0]]}


def test_unknown_table_has_no_expectations():
    assert sl.check_stage_columns({"stg_whatever": _Frame([])}) == {}


def test_set_stage_conf_uses_dynamic_partitions(fake_spark):
    sl.set_stage_conf(fake_spark)
    assert fake_spark.conf.values == {
        "hive.exec.dynamic.partition": "true",
        "hive.exec.dynamic.partition.mode": "nonstrict",
    }


def test_expected_cols_against_catalog():
    from lakeio.get_schema import load_catalog
    cat = load_catalog()
    for tbl, cols in sl.EXPECTED_COLS.items():
        row = cat[(sl.STG + "." + tbl).upper()]
        catalog_cols = [c.split(":")[0] for c in row["columns"].split("|")]
        missing = sorted(set(cols) - set(catalog_cols))
        assert missing == [], tbl


def test_card_limits_positive():
    assert min(sl.CARD_LIMITS.values()) > 0
    assert sl.LOOKBACK_DAYS == 3


class _MaxSpark(object):
    def __init__(self, value):
        self.value = value
        self.statements = []

    def sql(self, stmt):
        self.statements.append(stmt)
        outer = self

        class _R(object):
            def first(self):
                return None if outer.value == "none" else {"mx": outer.value}
        return _R()


def test_latest_partition():
    s = _MaxSpark("2025-07-27")
    assert sl.latest_partition(s, sl.RAW + ".raw_customer_master") == "2025-07-27"
    assert s.statements[0].startswith("SELECT max(load_date)")


def test_latest_partition_custom_column():
    s = _MaxSpark("2025-07-25")
    sl.latest_partition(s, "x.y", part_col="business_date")
    assert "max(business_date)" in s.statements[0]


def test_latest_partition_no_row():
    assert sl.latest_partition(_MaxSpark("none"), "x.y") is None


def test_hold_types_and_sources():
    assert set(sl.HOLD_TXN_TYPES) == {"HLD", "PND"}
    assert set(sl.SOURCE_SYS) == {"DEP", "LN", "CRD"}
    assert sl.DEFAULT_LOAD_DATE == "2025-07-27"
