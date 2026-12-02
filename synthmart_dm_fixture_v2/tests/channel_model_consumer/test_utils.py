import os

import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_consumer import utils as u


def test_next_prev_period():
    assert u.next_period("202512") == "202601"
    assert u.next_period("202507") == "202508"
    assert u.prev_period("202501") == "202412"
    assert u.prev_period(u.next_period("202406")) == "202406"


def test_parquet_path_defaults():
    assert u.parquet_path() == "/tables/SYNTH_MART/CHANNEL_CONS/FD_CHANNEL_CONS_2025-07-27/202507.parquet"


def test_parquet_path_explicit():
    assert u.parquet_path("2025-06-29", "202506").endswith("FD_CHANNEL_CONS_2025-06-29/202506.parquet")


def test_zero_fill(spark):
    df = spark.createDataFrame([("C1", None, 3)], "cust_id string, mobile_sessions int, web_sessions int")
    out = u.zero_fill(df, ["mobile_sessions", "web_sessions", "not_a_col"])
    r = out.first()
    assert r["mobile_sessions"] == 0
    assert r["web_sessions"] == 3
    assert "not_a_col" not in out.columns


def test_cache_and_count(spark, capsys):
    df = spark.createDataFrame([(i,) for i in range(7)], "x int")
    cached, n = u.cache_and_count(df, "seven")
    assert n == 7
    assert cached.is_cached
    cached.unpersist()
    assert "cached seven: 7 rows" in capsys.readouterr().out


def test_ensure_dir_file_path(tmp_path):
    p = str(tmp_path / "plots" / "x.png")
    assert u.ensure_dir(p) == p
    assert os.path.isdir(str(tmp_path / "plots"))


def test_ensure_dir_dir_path(tmp_path):
    p = str(tmp_path / "out_dir")
    u.ensure_dir(p)
    assert os.path.isdir(p)


def test_log_step(capsys):
    t = u.log_step("features")
    assert t > 0
    assert "features" in capsys.readouterr().out
