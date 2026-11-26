"""Explicit read schemas for delimited landing files.

Text deliveries are read with these schemas (all strings) and typed in the
staging jobs, matching the synth_raw DDL in sql/ddl/01_synth_raw_tables.hql.
"""

from pyspark.sql.types import StringType, StructField, StructType

from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import TABLE_COLUMNS


def string_schema(table):
    return StructType([StructField(name, StringType(), True) for name, _ in TABLE_COLUMNS[table]])


ACCOUNTS_RAW_SCHEMA = string_schema(tn.RAW_ACCOUNTS)
TRANSACTIONS_RAW_SCHEMA = string_schema(tn.RAW_TRANSACTIONS)
PRODUCTS_RAW_SCHEMA = string_schema(tn.RAW_PRODUCTS)
MERCHANTS_RAW_SCHEMA = string_schema(tn.RAW_MERCHANTS)
BRANCHES_RAW_SCHEMA = string_schema(tn.RAW_BRANCHES)
FX_RATES_RAW_SCHEMA = string_schema(tn.RAW_FX_RATES)

DELIMITERS = {
    tn.RAW_ACCOUNTS: ",",
    tn.RAW_TRANSACTIONS: "|",
    tn.RAW_PRODUCTS: ",",
    tn.RAW_MERCHANTS: "\t",
    tn.RAW_BRANCHES: ",",
    tn.RAW_FX_RATES: ",",
}
