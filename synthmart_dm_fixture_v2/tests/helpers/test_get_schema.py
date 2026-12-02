import os
import importlib
import pytest
T = pytest.importorskip("pyspark.sql.types")
import csv
pytest.importorskip("pyspark")
from lakeio.get_schema import get_partition_columns, load_catalog


# lakeio/__init__ re-exports the function, so `from lakeio import get_schema` is NOT the module
gs = importlib.import_module("lakeio.get_schema")
from lakeio.get_schema import get_schema, load_catalog, _to_spark_type


def test_catalog_loads(repo_root):
    cat = load_catalog()
    # 63 tables in the synthetic catalog
    assert len(cat) >= 60
    assert all(k == k.upper() for k in cat)


def test_catalog_path_points_at_repo_root(repo_root):
    assert os.path.dirname(gs._CATALOG) == repo_root
    assert os.path.exists(gs._CATALOG)


def test_daily_balances_schema_with_partitions():
    schema = get_schema("SYNTH_CORE.core_daily_balances")
    names = schema.fieldNames()
    assert names[0] == "cust_id"
    # partition column is appended at the end
    assert names[-1] == "business_date"
    assert "avg_bal_mtd" in names


def test_rm_book_without_partitions():
    schema = get_schema("SYNTH_MART.mart_rm_book", include_partitions=False)
    names = schema.fieldNames()
    assert "business_date" not in names
    assert names == ["a_user_id", "cust_id", "rm_role_cd", "book_bal", "book_rev"]
    fields = {f.name: f.dataType for f in schema.fields}
    assert fields["book_bal"] == T.DecimalType(18, 2)


def test_lowercase_name_is_accepted():
    # load_catalog upper-cases the keys so callers can be sloppy
    upper = load_catalog()
    some = sorted(upper)[0]
    assert get_schema(some.lower()).fieldNames() == get_schema(some).fieldNames()


def test_unknown_table_raises():
    with pytest.raises(KeyError):
        get_schema("NOT_A_DB.not_a_table")


def test_type_mapping_simple():
    assert _to_spark_type("string") == T.StringType()
    assert _to_spark_type(" BIGINT ") == T.LongType()
    assert _to_spark_type("smallint") == T.ShortType()
    assert _to_spark_type("tinyint") == T.ByteType()
    assert _to_spark_type("timestamp") == T.TimestampType()


def test_type_mapping_decimal():
    d = _to_spark_type("decimal(20,2)")
    assert d.precision == 20
    assert d.scale == 2


def test_type_mapping_unknown():
    with pytest.raises(KeyError):
        _to_spark_type("varchar(10)")


def test_every_catalog_table_parses():
    # all column specs in the catalog must map to a spark type
    bad = []
    for name in load_catalog():
        try:
            get_schema(name)
        except Exception as e:  # noqa
            bad.append((name, str(e)))
    assert bad == []


# def test_struct_matches_ddl():
#     # TODO compare with sql/ddl/*.hql once the parser from the notebook is moved in
#     pass


# ------------------------------------------------------------
# moved in from test_get_schema_partitions.py
def test_txn_enriched_partition():
    assert get_partition_columns("SYNTH_STAGE.stg_txn_enriched") == ["txn_month"]


def test_unpartitioned_dim():
    assert get_partition_columns("SYNTH_CORE.core_household") == []


def test_partition_names_have_no_type():
    for name in load_catalog():
        parts = get_partition_columns(name)
        assert all(":" not in p for p in parts), name


def test_catalog_partitions_are_known_names():
    allowed = {"load_date", "business_date", "period", "run_date", "txn_month", "event_date", "snapshot_month",
               "ods_business_dt"}  # mainframe-style raw snapshots (retention model sources)
    seen = set()
    for name in load_catalog():
        seen.update(get_partition_columns(name))
    assert seen <= allowed


def test_custom_catalog_path(tmp_path):
    # load_catalog / get_partition_columns take a path, handy for a one-off catalog
    p = tmp_path / "cat.csv"
    with open(str(p), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["qualified_name", "columns", "partition_columns"])
        w.writerow(["X_DB.tbl_one", "a:string|b:int", "dt:string|hr:string"])
    assert get_partition_columns("x_db.tbl_one", path=str(p)) == ["dt", "hr"]
