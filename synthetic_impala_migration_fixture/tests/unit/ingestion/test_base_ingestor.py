import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.ingestion.base_ingestor import BaseIngestor, key_filter_expr  # noqa: E402


class _Accounts(BaseIngestor):
    source = "accounts"

    def to_stage(self, df, run_date):
        return df


def test_key_filter_expr_covers_every_key():
    expr = key_filter_expr(["a", "b"])
    assert expr.count("IS NOT NULL") == 2
    assert " AND " in expr


def test_subclass_resolves_tables_from_config():
    ing = _Accounts()
    assert ing.raw_table == tn.RAW_ACCOUNTS
    assert ing.stage_table == tn.STG_ACCOUNTS
    assert ing.partition == "load_date"


def test_split_valid_separates_blank_keys(spark):
    df = spark.createDataFrame([("A1",), ("  ",), (None,)], "account_id string")
    good, bad = _Accounts().split_valid(df)
    assert good.count() == 1
    assert bad.count() == 2


def test_base_to_stage_is_abstract():
    with pytest.raises(NotImplementedError):
        BaseIngestor.to_stage(object(), None, "2024-03-31")
