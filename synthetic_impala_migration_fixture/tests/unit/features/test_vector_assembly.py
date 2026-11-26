import pytest

pytest.importorskip("pyspark")

from synthmart.features import vector_assembly as va  # noqa: E402
from synthmart.features.feature_registry import MODEL_FEATURES  # noqa: E402


def test_model_input_columns():
    assert va.model_input_columns() == MODEL_FEATURES
    assert va.model_input_columns(["x"])[-1] == "x"


def test_assemble(spark):
    df = spark.createDataFrame([(1, 2, None)], "customer_sk BIGINT, a INT, b DOUBLE")
    out = va.assemble(df, ["a", "b"]).first()
    assert list(out.features.toArray()) == [2.0, 0.0]
    assert va.build_assembler(["a"]).getHandleInvalid() == "keep"
