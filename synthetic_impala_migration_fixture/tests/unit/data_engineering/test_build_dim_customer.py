import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.data_engineering import build_dim_customer as job  # noqa: E402


def test_job_reads_and_writes_dimension():
    assert tn.STG_CUSTOMERS in job.INPUTS
    assert job.OUTPUTS == [tn.CORE_DIM_CUSTOMER]


def test_full_name():
    assert job.full_name("Alex", "Sample") == "Alex Sample"
    assert job.full_name(None, "Sample") == "Sample"
    assert job.full_name(None, None) is None


def test_prepare_incoming(spark):
    stage = spark.createDataFrame(
        [("C1", "Alex", "Sample", 1985, "a***@example.invalid", ["5550100000", "5550100001"],
          ("1 Test Way", "Springfield", "NORTH", "00000", "XX"), "MASS")],
        "customer_id string, first_name string, last_name string, birth_year int, email_masked string, "
        "phone_numbers array<string>, address struct<line1:string,city:string,region:string,"
        "postal_code:string,country:string>, segment string").withColumn("created_ts", F.current_timestamp())
    row = job.prepare_incoming(stage).collect()[0]
    assert row.full_name == "Alex Sample"
    assert row.primary_phone == "5550100000"
    assert len(row.record_hash) == 64
