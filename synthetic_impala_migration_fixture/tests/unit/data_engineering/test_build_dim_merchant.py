import pytest

pytest.importorskip("pyspark")

from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.dataframe_utils import missing_columns  # noqa: E402
from synthmart.data_engineering import build_dim_merchant as job  # noqa: E402


def test_category_group():
    assert job.category_group("5411") == "GROCERY"
    assert job.category_group("0000") == "OTHER"


def test_transform(spark):
    stage = spark.createDataFrame(
        [("M1", " Corner Grocer ", "5411", "Springfield", "NORTH", None),
         ("M1", "Corner Grocer", "5411", "Springfield", "NORTH", None),
         ("M2", "Gadget Hut", "9999", "Shelbyville", "SOUTH", None)],
        "merchant_id string, merchant_name string, category_code string, city string, region string, "
        "onboard_date date")
    out = job.transform(stage)
    assert missing_columns(out, tn.CORE_DIM_MERCHANT) == []
    groups = {r.merchant_id: r.category_group for r in out.collect()}
    assert groups == {"M1": "GROCERY", "M2": "OTHER"}
