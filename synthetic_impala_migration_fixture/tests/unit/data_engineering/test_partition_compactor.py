import pytest

pytest.importorskip("pyspark")

from synthmart.data_engineering import partition_compactor as job  # noqa: E402

MB = 1024 * 1024


@pytest.mark.parametrize("size,expected", [(0, 1), (100 * MB, 1), (256 * MB, 1), (257 * MB, 2), (2048 * MB, 8)])
def test_target_file_count(size, expected):
    assert job.target_file_count(size) == expected


def test_needs_compaction():
    assert job.needs_compaction(80, 100)
    assert not job.needs_compaction(10, 100)
    assert not job.needs_compaction(1, 1)


def test_compacted_tables_are_partitioned_facts():
    assert set(job.COMPACT_TABLES) == set(job.OUTPUTS)
