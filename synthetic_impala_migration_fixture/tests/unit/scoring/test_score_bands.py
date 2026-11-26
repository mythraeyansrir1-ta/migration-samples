import pytest

from synthmart.scoring import score_bands as sb


def test_band_for_edges():
    assert sb.band_for(0.0) == "A"
    assert sb.band_for(0.05) == "B"
    assert sb.band_for(0.999) == "E"
    assert sb.band_for(None) is None
    with pytest.raises(ValueError):
        sb.band_for(1.5)


def test_band_counts():
    assert sb.band_counts([0.01, 0.02, 0.3, None]) == {"A": 2, "B": 0, "C": 0, "D": 1, "E": 0}


def test_band_column_matches_python(spark):
    df = spark.createDataFrame([(s,) for s in (0.01, 0.1, 0.2, 0.3, 0.9)], "score DOUBLE")
    got = [r.b for r in df.select(sb.band_column("score").alias("b")).collect()]
    assert got == [sb.band_for(s) for s in (0.01, 0.1, 0.2, 0.3, 0.9)]
