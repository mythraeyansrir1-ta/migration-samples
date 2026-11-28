"""Unit tests for store_analytics.common.schema_registry."""
import subprocess
import sys

import pytest

from store_analytics.common import schema_registry as sr
from store_analytics.common import table_registry as tr
from store_analytics.common.table_registry import Tables

types = pytest.importorskip("pyspark.sql.types")


def test_registry_is_consistent_with_table_registry():
    assert sr.validate_registry() == []
    assert set(sr.TABLE_SCHEMAS) == set(tr.all_tables())
    partitioned = set(name for name in tr.all_tables() if tr.partition_columns(name))
    assert set(sr.PARTITION_SCHEMAS) == partitioned
    assert len(sr.RAW_FEED_TABLES) == 12


def test_module_imports_without_pyspark():
    code = ("import sys; sys.modules['pyspark'] = None\n"
            "from store_analytics.common import schema_registry as sr\n"
            "print(len(sr.ddl_columns('synth_core.fact_sales_line')))")
    src = sr.__file__.rsplit("store_analytics", 1)[0]
    output = subprocess.check_output([sys.executable, "-c", code], cwd=src, universal_newlines=True)
    assert output.strip() == "31"


@pytest.mark.parametrize("table", sorted(sr.TABLE_SCHEMAS))
def test_every_schema_parses_to_struct_type(table):
    schema = sr.get_table_schema(table, include_partitions=True)
    assert isinstance(schema, types.StructType)
    assert schema.fieldNames() == sr.column_names(table, include_partitions=True)
    assert sr.to_ddl(schema) == sr.table_ddl(table, include_partitions=True)
    assert sr.compare_schemas(table, schema) == []


def test_column_order_and_partitions():
    assert sr.column_names(Tables.STG_POS_TRANSACTIONS)[:4] == ["txn_id", "store_id", "register_id", "txn_ts"]
    assert sr.column_names(Tables.STG_POS_TRANSACTIONS)[-1] == "load_ts"
    assert sr.column_names(Tables.STG_POS_TRANSACTIONS, include_partitions=True)[-1] == "business_dt"
    assert sr.partition_ddl_columns(Tables.MART_CUSTOMER_MODEL_SCORES) == [("score_dt", "STRING"),
                                                                           ("model_family", "STRING")]
    assert sr.partition_ddl_columns(Tables.DIM_DATE) == []
    assert len(sr.column_names(Tables.MART_CUSTOMER_360)) == 33
    assert ("rate", "DECIMAL(18,8)") in sr.ddl_columns(Tables.STG_FX_RATES)
    assert sr.ddl_columns(Tables.FACT_WEB_SESSIONS)[-3] == ("event_type_counts", "MAP<STRING,INT>")


def test_nested_types_become_spark_types():
    schema = sr.get_table_schema(Tables.STG_ECOM_ORDERS)
    items = schema["items"].dataType
    assert isinstance(items, types.ArrayType)
    assert items.elementType.fieldNames() == ["sku_id", "qty", "unit_price", "discount_amt", "promo_id"]
    assert items.elementType["unit_price"].dataType == types.DecimalType(18, 2)
    assert schema["ship_to"].dataType.fieldNames() == ["city", "region_cd", "postal_cd", "country_cd"]
    scores = sr.get_table_schema(Tables.MART_CUSTOMER_MODEL_SCORES)
    assert scores["score_details"].dataType == types.MapType(types.StringType(), types.DoubleType(), True)
    assert scores["top_drivers"].dataType.elementType.fieldNames() == ["feature", "contribution"]
    assert sr.get_table_schema(Tables.DIM_SUPPLIER)["rating"].dataType == types.DecimalType(3, 2)


def test_raw_feed_schemas():
    pos = sr.get_raw_schema("pos_transactions")
    assert all(isinstance(f.dataType, types.StringType) for f in pos.fields)
    assert "ingest_dt" not in pos.fieldNames()
    loyalty = sr.get_raw_schema("loyalty_events")
    assert loyalty["points"].dataType == types.LongType()
    assert sr.get_raw_schema(Tables.RAW_PROMOTIONS)["channels"].dataType == types.ArrayType(types.StringType(), True)
    with pytest.raises(KeyError):
        sr.get_raw_schema("store_master")


def test_parse_ddl_schema_handles_hive_syntax():
    schema = sr.parse_ddl_schema(
        "`order id` STRING COMMENT 'web store id, it\\'s unique', "
        "lines array<struct<sku: string, qty: int COMMENT 'units', price: decimal(9)>>, "
        "attrs MAP<STRING, ARRAY<DOUBLE>>, ratio DOUBLE PRECISION, amount NUMERIC, code VARCHAR(10), flag BOOL")
    assert schema.fieldNames() == ["order id", "lines", "attrs", "ratio", "amount", "code", "flag"]
    assert schema["order id"].metadata == {"comment": "web store id, it's unique"}
    assert schema["lines"].dataType.elementType["price"].dataType == types.DecimalType(9, 0)
    assert schema["attrs"].dataType == types.MapType(types.StringType(), types.ArrayType(types.DoubleType()))
    assert schema["ratio"].dataType == types.DoubleType()
    assert schema["amount"].dataType == types.DecimalType(10, 0)
    assert schema["code"].dataType == types.StringType()
    assert schema["flag"].dataType == types.BooleanType()


@pytest.mark.parametrize("ddl,message", [
    ("", "empty"),
    ("a INT,", "end of DDL"),
    ("a ARRAY<INT", "expected '>'"),
    ("a MAP<ARRAY<INT>,INT>", "MAP keys"),
    ("a DECIMAL(40,2)", "invalid DECIMAL"),
    ("a DECIMAL(5,6)", "invalid DECIMAL"),
    ("a GEOMETRY", "unknown type"),
    ("a INT, A STRING", "duplicate"),
    ("a UNIONTYPE<INT,STRING>", "UNIONTYPE"),
    ("a INT COMMENT 42", "quoted string"),
    ("a INT; DROP TABLE x", "unexpected character"),
])
def test_parser_errors(ddl, message):
    with pytest.raises(sr.DdlParseError) as excinfo:
        sr.parse_ddl_columns(ddl)
    assert message in str(excinfo.value)


def test_canonical_types_and_round_trip():
    assert sr.canonical_type("array< struct< Feature:string, contribution : double > >") == \
        "ARRAY<STRUCT<feature:STRING,contribution:DOUBLE>>"
    assert sr.canonical_type(types.LongType()) == "BIGINT"
    assert sr.canonical_type("integer") == "INT"
    nested = sr.get_table_schema(Tables.STG_CUSTOMER_CDC)["address"].dataType
    assert sr.canonical_type(nested) == \
        "STRUCT<line1:STRING,city:STRING,region_cd:STRING,postal_cd:STRING,country_cd:STRING>"
    for table in (Tables.RAW_ECOM_ORDERS, Tables.FACT_WEB_SESSIONS, Tables.AUDIT_JOB_RUN_LOG):
        assert sr.parse_ddl_schema(sr.table_ddl(table)) == sr.get_table_schema(table)


def test_view_schema_aliases():
    assert sr.column_names(Tables.V_CUSTOMER_CURRENT) == sr.column_names(Tables.DIM_CUSTOMER)
    assert sr.get_table_schema(Tables.V_PRODUCT_CURRENT) == sr.get_table_schema(Tables.DIM_PRODUCT)
    with pytest.raises(KeyError) as excinfo:
        sr.get_table_schema(Tables.V_SALES_ENRICHED)
    assert "synth_core.fact_sales_line" in str(excinfo.value)


def test_compare_schemas_reports_changes():
    expected = "store_id STRING, net_amt DECIMAL(18,2), qty INT, load_ts TIMESTAMP"
    actual = types.StructType([
        types.StructField("STORE_ID", types.StringType()),
        types.StructField("net_amt", types.DecimalType(18, 4)),
        types.StructField("load_ts", types.TimestampType()),
        types.StructField("channel", types.StringType()),
    ])
    changes = sr.compare_schemas(expected, actual)
    assert changes == [
        {"column_name": "net_amt", "change_type": "TYPE_CHANGED", "expected_type": "DECIMAL(18,2)",
         "observed_type": "DECIMAL(18,4)"},
        {"column_name": "qty", "change_type": "REMOVED", "expected_type": "INT", "observed_type": None},
        {"column_name": "channel", "change_type": "ADDED", "expected_type": None, "observed_type": "STRING"},
    ]
    assert sr.compare_schemas([("a", "INT"), ("b", "STRING")], {"a": "INT", "b": "STRING"}) == []


def test_compare_schemas_nested_and_order():
    old = "ship_to STRUCT<city:STRING,postal_cd:STRING>, id STRING"
    new = "id STRING, ship_to STRUCT<city:STRING,postal_cd:STRING,country_cd:STRING>"
    changes = sr.compare_schemas(old, new)
    assert [c["change_type"] for c in changes] == ["TYPE_CHANGED"]
    assert changes[0]["observed_type"] == "STRUCT<city:STRING,postal_cd:STRING,country_cd:STRING>"
    ordered = sr.compare_schemas("a INT, b INT, c INT", "a INT, c INT, b INT", check_order=True)
    assert [(c["column_name"], c["change_type"]) for c in ordered] == [("b", "POSITION_CHANGED"),
                                                                        ("c", "POSITION_CHANGED")]
    assert sr.compare_schemas("a INT, b INT", "b INT, a INT") == []


def test_compare_schemas_with_registered_table_includes_partitions():
    observed = sr.get_table_schema(Tables.FACT_RETURNS, include_partitions=False)
    changes = sr.compare_schemas(Tables.FACT_RETURNS, observed)
    assert changes == [{"column_name": "return_dt", "change_type": "REMOVED", "expected_type": "STRING",
                        "observed_type": None}]


@pytest.mark.parametrize("old,new,expected", [
    ("INT", "BIGINT", True), ("BIGINT", "INT", False), ("FLOAT", "DOUBLE", True), ("INT", "DOUBLE", True),
    ("BIGINT", "DOUBLE", False), ("DECIMAL(18,2)", "DECIMAL(20,4)", True), ("DECIMAL(18,2)", "DECIMAL(18,4)", False),
    ("INT", "DECIMAL(12,2)", True), ("VARCHAR(20)", "STRING", True), ("STRING", "INT", False),
    ("ARRAY<INT>", "ARRAY<INT>", True),
])
def test_is_widening(old, new, expected):
    assert sr.is_widening(old, new) is expected


def test_cli_check_and_table(capsys):
    assert sr.main(["--check"]) == 0
    assert "0 problem(s)" in capsys.readouterr().out
    assert sr.main(["--table", Tables.STG_FX_RATES]) == 0
    out = capsys.readouterr().out
    assert "rate_dt" in out and "(partition)" in out
    assert sr.main(["--layer", "audit"]) == 0
    assert len(capsys.readouterr().out.strip().splitlines()) == 4


@pytest.mark.spark
def test_spark_accepts_every_schema(spark):
    for table in sr.TABLE_SCHEMAS:
        frame = spark.createDataFrame([], sr.get_table_schema(table, include_partitions=True))
        assert frame.columns == sr.column_names(table, include_partitions=True)


@pytest.mark.spark
def test_sample_rows_conform_to_registry(spark):
    from sa_testkit import sample_rows
    from sa_testkit.spark_helpers import table_df

    for table in sample_rows.ROWS_BY_TABLE:
        rows = sample_rows.rows_for(table)
        frame = table_df(spark, table, rows)
        assert sr.compare_schemas(sr.get_table_schema(table, include_partitions=True), frame.schema) == [], table
        assert frame.count() == len(rows), table
