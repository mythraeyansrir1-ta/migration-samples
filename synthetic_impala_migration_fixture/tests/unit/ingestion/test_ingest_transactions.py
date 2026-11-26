import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.ingestion import ingest_transactions as job  # noqa: E402


def test_inputs_are_landing_paths():
    assert job.INPUTS == ["/data/landing/transactions"]
    assert tn.STG_TRANSACTIONS in job.OUTPUTS


def test_batch_id_from_path():
    path = "hdfs://synthns/data/landing/transactions/load_date=2024-03-31/batch_id=b02"
    assert job.batch_id_from_path(path) == "b02"
    assert job.batch_id_from_path("/data/landing/transactions/load_date=2024-03-31") is None


def test_raw_field_list_matches_catalog():
    assert job.RAW_FIELDS[0] == "txn_id"
    assert len(job.RAW_FIELDS) == 9


def test_transform_derives_txn_date(spark):
    df = spark.createDataFrame(
        [("T1", "A1", "M1", "2024-03-30 23:59:01", "12.50", "eur", " pos ", "purchase", "posted", "b01")],
        job.RAW_FIELDS + ["batch_id"])
    out = job.transform(df)
    assert missing_columns(out, tn.STG_TRANSACTIONS) == []
    row = out.collect()[0]
    assert row.txn_date == "2024-03-30"
    assert (row.currency_code, row.channel, row.txn_type) == ("EUR", "POS", "PURCHASE")
