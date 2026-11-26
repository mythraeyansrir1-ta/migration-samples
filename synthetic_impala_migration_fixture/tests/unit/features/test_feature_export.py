import pytest

pytest.importorskip("pyspark")
pd = pytest.importorskip("pandas")

from synthmart.features import feature_export as fe  # noqa: E402
from synthmart.features.feature_registry import MODEL_FEATURES  # noqa: E402


def test_file_and_put_command():
    assert fe.export_file_name("2024-03-31") == "feature_snapshot_20240331.csv"
    cmd = fe.put_cmd("/tmp/x.csv", "2024-03-31")
    assert cmd[:4] == ["hdfs", "dfs", "-put", "-f"]
    assert cmd[-1].startswith(fe.EXPORT_DIR)


def test_select_snapshot():
    row = dict((f, 1) for f in MODEL_FEATURES)
    pdf = pd.DataFrame([dict(row, customer_sk=2, feature_date="2024-03-31"),
                        dict(row, customer_sk=1, feature_date="2024-03-31"),
                        dict(row, customer_sk=3, feature_date="2024-02-29")])
    out = fe.select_snapshot(pdf, "2024-03-31")
    assert list(out["customer_sk"]) == [1, 2]
    assert list(out.columns) == ["customer_sk"] + MODEL_FEATURES
