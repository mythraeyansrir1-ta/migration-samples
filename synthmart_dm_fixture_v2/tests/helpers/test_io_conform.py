import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import IntegerType, FloatType, StringType

from lakeio import io as lio

PEN_TABLE = "SYNTH_MART.mart_product_penetration"


@pytest.fixture
def pen_df(spark):
    rows = [
        ("NE", "CARD", "0.25", 120, "extra"),
        ("SE", "DDA", "0.91", 400, "extra"),
    ]
    return spark.createDataFrame(rows, ["region_cd", "product_family", "penetration_pct", "cust_cnt", "junk_col"])


def test_conform_orders_columns_like_catalog(pen_df):
    out = lio._conform(pen_df, PEN_TABLE)
    assert out.columns == ["region_cd", "product_family", "penetration_pct", "cust_cnt", "period"]


def test_conform_casts_types(pen_df):
    out = lio._conform(pen_df, PEN_TABLE)
    types = {f.name: f.dataType for f in out.schema.fields}
    assert types["cust_cnt"] == IntegerType()
    assert types["penetration_pct"] == FloatType()
    assert types["region_cd"] == StringType()


def test_conform_adds_missing_partition_as_null(pen_df):
    out = lio._conform(pen_df, PEN_TABLE)
    row = out.where("region_cd = 'NE'").first()
    assert row["period"] is None
    assert abs(row["penetration_pct"] - 0.25) < 1e-6


def test_conform_drops_extra_columns(pen_df):
    out = lio._conform(pen_df, PEN_TABLE)
    assert "junk_col" not in out.columns
    assert out.count() == 2


def test_write_hive_table_calls_insert_into(monkeypatch, pen_df):
    # no metastore in the unit tests: check what would be passed to insertInto
    calls = {}

    class _Writer(object):
        def insertInto(self, name, overwrite=False):
            calls["name"] = name
            calls["overwrite"] = overwrite

    class _Wrapped(object):
        def __init__(self, df):
            self._df = df
            self.columns = df.columns
            self.write = _Writer()

    monkeypatch.setattr(lio, "_conform", lambda df, t: _Wrapped(df))
    n = lio.write_hive_table_from_schema(None, pen_df, PEN_TABLE, mode="overwrite")
    assert n == len(pen_df.columns)
    assert calls == {"name": PEN_TABLE, "overwrite": True}
