"""encoders.py imports OneHotEncoderEstimator at module level (Spark 2.4 only)."""

import pytest

pytest.importorskip("pyspark")

try:
    from synthmart.features import encoders
except ImportError as err:  # Spark >= 3.0 renamed the estimator to OneHotEncoder
    pytest.skip("Spark 2.4 ML API not available: %s" % err, allow_module_level=True)


def test_column_names():
    assert encoders.index_column("score_band") == "score_band_idx"
    assert encoders.encoded_column_names(["a", "b"]) == ["a_ohe", "b_ohe"]


def test_build_stages():
    stages = encoders.build_encoding_stages(["top_channel"])
    assert len(stages) == 2
    assert stages[-1].getOutputCols() == ["top_channel_ohe"]
