"""Static description of every landing source.

One entry per delivery feed: which raw table sits over the landing folder,
which stage table it feeds, the file format and the business key.
"""

import os

from synthmart.common import table_names as tn

SHELL_EXECUTE_ENV = "SYNTH_EXECUTE_SHELL"

SOURCE_CONFIG = {
    "accounts": {
        "raw_table": tn.RAW_ACCOUNTS,
        "stage_table": tn.STG_ACCOUNTS,
        "landing_dir": "accounts",
        "format": "csv",
        "key_cols": ["account_id"],
        "partition": "load_date",
    },
    "customers": {
        "raw_table": tn.RAW_CUSTOMERS,
        "stage_table": tn.STG_CUSTOMERS,
        "landing_dir": "customers",
        "format": "json",
        "key_cols": ["customer_id"],
        "partition": "load_date",
    },
    "transactions": {
        "raw_table": tn.RAW_TRANSACTIONS,
        "stage_table": tn.STG_TRANSACTIONS,
        "landing_dir": "transactions",
        "format": "psv",
        "key_cols": ["txn_id"],
        "partition": "load_date",
    },
    "applications": {
        "raw_table": tn.RAW_APPLICATIONS,
        "stage_table": tn.STG_APPLICATIONS,
        "landing_dir": "applications",
        "format": "avro",
        "key_cols": ["application_id"],
        "partition": "load_date",
    },
    "interactions": {
        "raw_table": tn.RAW_INTERACTIONS,
        "stage_table": tn.STG_INTERACTIONS,
        "landing_dir": "interactions",
        "format": "json",
        "key_cols": ["interaction_id"],
        "partition": "event_date",
    },
    "bureau": {
        "raw_table": tn.RAW_BUREAU_SCORES,
        "stage_table": tn.STG_BUREAU_SCORES,
        "landing_dir": "bureau",
        "format": "parquet",
        "key_cols": ["customer_id"],
        "partition": "batch_id",
    },
    # Reference feeds staged by HiveQL (sql/staging/) rather than Python.
    "products": {
        "raw_table": tn.RAW_PRODUCTS,
        "stage_table": tn.STG_PRODUCTS,
        "landing_dir": "products",
        "format": "csv",
        "key_cols": ["product_code"],
        "partition": None,
    },
    "merchants": {
        "raw_table": tn.RAW_MERCHANTS,
        "stage_table": tn.STG_MERCHANTS,
        "landing_dir": "merchants",
        "format": "tsv",
        "key_cols": ["merchant_id"],
        "partition": None,
    },
    "fx_rates": {
        "raw_table": tn.RAW_FX_RATES,
        "stage_table": tn.STG_FX_RATES,
        "landing_dir": "fx_rates",
        "format": "csv",
        "key_cols": ["rate_date", "from_currency", "to_currency"],
        "partition": "load_date",
    },
}

PYTHON_STAGED_SOURCES = ("accounts", "customers", "transactions", "applications", "interactions", "bureau")
DAILY_SOURCES = ("accounts", "customers", "transactions", "applications", "interactions", "fx_rates")


def source_for_raw_table(table):
    for name, cfg in SOURCE_CONFIG.items():
        if cfg["raw_table"] == table:
            return name
    raise KeyError(table)


def shell_dry_run(dry_run, environ=None):
    """Shell commands only execute when not a dry run AND SYNTH_EXECUTE_SHELL=1."""
    environ = os.environ if environ is None else environ
    return bool(dry_run) or environ.get(SHELL_EXECUTE_ENV) != "1"
