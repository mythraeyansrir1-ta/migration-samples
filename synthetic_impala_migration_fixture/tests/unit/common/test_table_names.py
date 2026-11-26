import pytest

from synthmart.common import table_names as tn


def test_catalog_size_and_schemas():
    assert len(tn.ALL_TABLES) == 58
    assert set(tn.SCHEMAS) == {t.split(".")[0] for t in tn.ALL_TABLES}


def test_constants_are_unique_fully_qualified_lowercase():
    names = list(tn.ALL_TABLES)
    assert len(names) == len(set(names))
    for name in names:
        schema, table = tn.split_table(name)
        assert schema.startswith("synth_") and table == table.lower()


def test_split_table_rejects_unqualified_names():
    with pytest.raises(ValueError):
        tn.split_table("dim_customer")


def test_views_and_schema_filter():
    assert tn.is_view(tn.CORE_VW_ACTIVE_ACCOUNTS)
    assert not tn.is_view(tn.CORE_DIM_ACCOUNT)
    assert tn.TABLE_TYPES[tn.AUDIT_BATCH_CONTROL] == "MANAGED"
    assert tn.TABLE_TYPES[tn.RAW_ACCOUNTS] == "EXTERNAL"
    raw = tn.tables_in_schema("synth_raw")
    assert len(raw) == 10 and all(t.startswith("synth_raw.") for t in raw)
