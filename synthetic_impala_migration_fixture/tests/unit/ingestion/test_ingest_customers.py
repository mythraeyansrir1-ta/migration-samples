import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.ingestion import ingest_customers as job  # noqa: E402

RAW_SCHEMA = ("customer_id string, first_name string, last_name string, birth_year int, email string, "
              "phone_numbers array<string>, address struct<line1:string,city:string,region:string,"
              "postal_code:string,country:string>, segment string, created_ts string")


def test_clean_segment():
    assert job.clean_segment(" affluent ") == "AFFLUENT"
    assert job.clean_segment("vip") == "UNKNOWN"
    assert job.clean_segment(None) == "UNKNOWN"


def test_transform_masks_and_normalizes(spark, run_date):
    raw = spark.createDataFrame(
        [("C1", " alex ", "sample", 1985, "Alex.Sample@example.invalid", ["(555) 010-0000"],
          ("1 Test Way", "Springfield", "NORTH", "00000", "XX"), "mass", "2024-03-30 10:00:00")],
        RAW_SCHEMA)
    out = job.transform(raw, run_date)
    assert missing_columns(out, tn.STG_CUSTOMERS) == []
    row = out.collect()[0]
    assert row.email_masked == "a***@example.invalid"
    assert row.phone_numbers == ["5550100000"]
    assert row.first_name == "Alex"
    assert row.segment == "MASS"
