import pytest

pytest.importorskip("pyspark")

from synthmart.common.catalog_columns import PARTITION_COLUMNS  # noqa: E402
from synthmart.monitoring import partition_health as ph  # noqa: E402


def test_inputs_are_partitioned():
    assert all(t in PARTITION_COLUMNS for t in ph.INPUTS)


def test_parse_show_partitions():
    lines = ["txn_date=2024-03-30", "score_date=2024-03-31/model_name=risk_pd", "garbage"]
    assert ph.parse_show_partitions(lines) == ["2024-03-30", "2024-03-31"]


def test_missing_dates():
    present = ["2024-03-28", "2024-03-30"]
    assert ph.missing_dates(present, "2024-03-28", "2024-03-31") == ["2024-03-29", "2024-03-31"]
