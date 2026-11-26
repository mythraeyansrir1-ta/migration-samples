import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.ingestion import ingest_applications as job  # noqa: E402


def test_reads_landing_avro_with_legacy_package_name():
    assert job.AVRO_FORMAT == "com.databricks.spark.avro"
    assert "/data/landing/applications" in job.INPUTS
    assert job.OUTPUTS == [tn.STG_APPLICATIONS]


def test_transform_upper_cases_attribute_keys(spark, run_date):
    raw = spark.createDataFrame(
        [("AP1", "C1", "P01", "web", 2500.0, "2024-03-31 09:00:00", None, "2024-03-31 11:30:00",
          {"employment": "FT", "housing": "RENT"})],
        "application_id string, customer_id string, product_code string, channel string, "
        "requested_amount double, submitted_ts string, decision string, decision_ts string, "
        "attributes map<string,string>")
    row = job.transform(raw, run_date).collect()[0]
    assert set(row.attributes) == {"EMPLOYMENT", "HOUSING"}
    assert row.decision == "REFERRED"
    assert row.channel == "WEB"
