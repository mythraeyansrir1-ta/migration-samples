import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import StringType  # noqa: E402

from synthmart.common import schemas  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


@pytest.mark.parametrize("schema,table", [
    (schemas.ACCOUNTS_RAW_SCHEMA, tn.RAW_ACCOUNTS),
    (schemas.TRANSACTIONS_RAW_SCHEMA, tn.RAW_TRANSACTIONS),
    (schemas.PRODUCTS_RAW_SCHEMA, tn.RAW_PRODUCTS),
    (schemas.MERCHANTS_RAW_SCHEMA, tn.RAW_MERCHANTS),
    (schemas.BRANCHES_RAW_SCHEMA, tn.RAW_BRANCHES),
    (schemas.FX_RATES_RAW_SCHEMA, tn.RAW_FX_RATES),
])
def test_raw_schemas_follow_catalog_without_partitions(schema, table):
    assert schema.names == column_names(table, include_partitions=False)
    assert all(isinstance(f.dataType, StringType) and f.nullable for f in schema.fields)


def test_delimiters_match_ddl_row_formats():
    assert schemas.DELIMITERS[tn.RAW_TRANSACTIONS] == "|"
    assert schemas.DELIMITERS[tn.RAW_MERCHANTS] == "\t"
    assert schemas.DELIMITERS[tn.RAW_ACCOUNTS] == ","
    assert all(tn.TABLE_TYPES[t] == "EXTERNAL" for t in schemas.DELIMITERS)


def test_raw_text_fixture_parses_with_schema(spark, fixtures_dir):
    import os
    df = (spark.read.option("sep", "|").option("mode", "PERMISSIVE")
          .schema(schemas.TRANSACTIONS_RAW_SCHEMA)
          .csv(os.path.join(fixtures_dir, "common", "transactions_sample.psv")))
    assert df.count() == 6
    assert df.filter("txn_id = 'T0000004'").first().merchant_id is None
