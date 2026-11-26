import pytest

pytest.importorskip("pyspark")

from synthmart.analytics import segmentation as job  # noqa: E402
from synthmart.common import table_names as tn  # noqa: E402
from synthmart.common.catalog_columns import column_names  # noqa: E402


def test_features_exist_in_feature_table():
    assert set(job.FEATURES) <= set(column_names(tn.FEAT_STORE_WIDE))


def test_segment_label():
    assert job.segment_label(0) == "DORMANT"
    assert job.segment_label(9) == "SEGMENT_9"


def test_pipeline_is_seeded():
    stages = job.build_pipeline(k=3).getStages()
    assert stages[-1].getK() == 3
    assert stages[-1].getSeed() == job.SEED
