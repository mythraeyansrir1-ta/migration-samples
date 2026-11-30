# ProfileCollector is a plain python class: collect() merges partial dicts and persist()
# writes json. Neither touches spark.
import json
import os

import pytest

pytest.importorskip("pyspark")

from synthmart.ml_model.drift.profile_writer import ProfileCollector, partition_stats, profile_size_check


ROWS_A = [{"total_bal": 10.0, "bureau_score": 700}, {"total_bal": None, "bureau_score": 650}]
ROWS_B = [{"total_bal": 30.0, "bureau_score": None}]


def _partials():
    fn = partition_stats(["total_bal", "bureau_score"])
    return [next(fn(iter(ROWS_A))), next(fn(iter(ROWS_B)))]


def test_partition_stats():
    part = _partials()[0]
    assert part["total_bal"] == {"count": 1, "nulls": 1, "sum": 10.0, "sumsq": 100.0, "min": 10.0, "max": 10.0}
    assert part["bureau_score"]["count"] == 2


def test_collect_merges_partials():
    pc = ProfileCollector("balances", ["total_bal", "bureau_score"])
    pc.collect(_partials())
    assert pc.n_parts == 2
    s = pc.stats["total_bal"]
    assert s["count"] == 2 and s["nulls"] == 1
    assert s["min"] == 10.0 and s["max"] == 30.0


def test_profile_values():
    pc = ProfileCollector("balances", ["total_bal"]).collect(_partials())
    p = pc.profile("total_bal")
    assert p["mean"] == 20.0
    assert p["std"] == pytest.approx(10.0)
    assert p["null_rate"] == pytest.approx(1 / 3.0)
    assert p["version"] == 2


def test_profile_empty_feature():
    pc = ProfileCollector("g", ["x"])
    p = pc.profile("x")
    assert p["count"] == 0 and p["mean"] is None and p["null_rate"] is None


def test_persist_writes_json(tmp_path):
    pc = ProfileCollector("credit", ["bureau_score"]).collect(_partials())
    path = pc.persist(out_dir=str(tmp_path / "drift"), run_date="2025-07-27")
    assert os.path.basename(path) == "profile_credit_2025-07-27.json"
    data = json.load(open(path))
    assert data["bureau_score"]["count"] == 2


def test_profile_size_check():
    rows = [("m", "a", "x" * 10, "2025-07-27"), ("m", "b", "y" * 100, "2025-07-27")]
    assert profile_size_check(rows, max_bytes=50) == [("b", 100)]


def test_collect_new_feature_in_partial():
    # a feature that only shows up in a later partial is added on the fly
    pc = ProfileCollector("g", ["total_bal"])
    pc.collect([{"extra": {"count": 1, "nulls": 0, "sum": 2.0, "sumsq": 4.0, "min": 2.0, "max": 2.0}}])
    assert "extra" in pc.stats
    assert pc.stats["extra"]["sum"] == 2.0


def test_persist_default_name(tmp_path):
    pc = ProfileCollector("relationship", ["product_cnt"])
    path = pc.persist(out_dir=str(tmp_path))
    assert path.endswith("profile_relationship_latest.json")


def test_partition_stats_empty_partition():
    fn = partition_stats(["x"])
    acc = next(fn(iter([])))
    assert acc == {"x": {"count": 0, "nulls": 0, "sum": 0.0, "sumsq": 0.0, "min": None, "max": None}}
