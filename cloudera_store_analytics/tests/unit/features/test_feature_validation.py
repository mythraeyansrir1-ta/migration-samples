"""Tests for store_analytics.features.feature_validation."""
import math
import random

import pytest

from store_analytics.common.exceptions import DataQualityError
from store_analytics.features import feature_validation as fv
from store_analytics.features.feature_definitions import FeatureSpec


# ---------------------------------------------------------------------------------------------
# PSI
# ---------------------------------------------------------------------------------------------
def test_psi_identical_samples_is_zero():
    values = [float(i) for i in range(1000)]
    assert fv.population_stability_index(values, list(values), bins=10) == pytest.approx(0.0, abs=1e-12)


def test_psi_known_value_for_shifted_sample():
    expected = [float(i) for i in range(100)]
    actual = [float(i) for i in range(50, 150)]
    edges = fv.quantile_bin_edges(expected, 10)
    e = fv.bin_proportions(expected, edges)
    a = fv.bin_proportions(actual, edges)
    manual = sum((max(ai, 1e-4) - max(ei, 1e-4)) * math.log(max(ai, 1e-4) / max(ei, 1e-4)) for ei, ai in zip(e, a))
    psi = fv.population_stability_index(expected, actual, bins=10)
    assert psi == pytest.approx(manual)
    assert fv.psi_band(psi) == "SIGNIFICANT"


def test_psi_small_shift_is_stable():
    rnd = random.Random(7)
    ref = [rnd.gauss(0, 1) for _ in range(5000)]
    cur = [rnd.gauss(0.02, 1) for _ in range(5000)]
    psi = fv.population_stability_index(ref, cur)
    assert psi < fv.PSI_STABLE_MAX
    assert fv.psi_band(psi) == "STABLE"


def test_psi_ignores_none_nan_and_handles_numpy():
    np = pytest.importorskip("numpy")
    ref = np.array([1.0, 2.0, 3.0, 4.0, float("nan")])
    cur = [1.0, None, 2.0, 3.0, 4.0]
    assert fv.population_stability_index(ref, cur, bins=4) == pytest.approx(0.0, abs=1e-12)


def test_psi_empty_and_constant_reference():
    assert math.isnan(fv.population_stability_index([], [1.0]))
    assert math.isnan(fv.population_stability_index([1.0], [None]))
    psi = fv.population_stability_index([5.0] * 10, [5.0] * 5 + [9.0] * 5)
    assert psi > 0.25
    with pytest.raises(ValueError):
        fv.population_stability_index([1.0], [1.0], bins=1)


def test_quantile_edges_dedupe_ties():
    edges = fv.quantile_bin_edges([1, 1, 1, 1, 2, 3], bins=5)
    assert edges == sorted(set(edges))
    assert edges[0] == 1


def test_bucket_index_upper_bin_on_edge():
    assert fv._bucket_index(2.0, [1.0, 2.0, 3.0]) == 2
    assert fv._bucket_index(0.5, [1.0, 2.0]) == 0
    assert fv._bucket_index(9.0, [1.0, 2.0]) == 2


def test_categorical_psi_and_bands():
    same = {"LOW": 50, "HIGH": 50}
    assert fv.categorical_psi(same, dict(same)) == pytest.approx(0.0)
    moved = fv.categorical_psi({"LOW": 90, "HIGH": 10}, {"LOW": 50, "HIGH": 50, "CRITICAL": 5})
    assert moved > 0.25
    assert math.isnan(fv.categorical_psi({}, {}))
    assert fv.psi_band(0.15) == "MODERATE"
    assert fv.psi_band(float("nan")) is None


def test_psi_from_proportions_length_mismatch():
    with pytest.raises(ValueError):
        fv.psi_from_proportions([0.5, 0.5], [1.0])


# ---------------------------------------------------------------------------------------------
# frame validation
# ---------------------------------------------------------------------------------------------
SPECS = [
    FeatureSpec("customer_sk", "g", "t", "bigint", "key", 1, None, None, False, None, None, None),
    FeatureSpec("score", "g", "t", "int", "score", 1, 5, None, True, 10.0, None, None),
    FeatureSpec("segment", "g", "t", "string", "segment", None, None, ("A", "B"), True, None, None, None),
]


def _frame(spark, rows):
    return spark.createDataFrame(rows, "customer_sk bigint, score int, segment string")


def test_validate_clean_frame(spark):
    report = fv.validate_feature_frame(_frame(spark, [(1, 3, "A"), (2, 5, "B")]), SPECS, table="t",
                                       key_cols=["customer_sk"], check_duplicates=True)
    assert report.row_count == 2
    assert report.issues == []
    assert not report.has_errors
    assert report.profile["score"]["min"] == 3.0
    assert report.profile["score"]["max"] == 5.0
    assert report.to_metrics()["validation.rows"] == 2
    assert report.raise_for_errors() is report


def test_validate_flags_every_issue_type(spark):
    rows = [(1, 7, "A"), (None, None, "Z"), (1, None, "B"), (4, 0, None)]
    specs = SPECS + [FeatureSpec("missing_col", "g", "t", "int", "", None, None, None, True, None, None, None)]
    report = fv.validate_feature_frame(_frame(spark, rows), specs, table="t", key_cols=["customer_sk"],
                                       check_duplicates=True)
    checks = dict((i.check, i) for i in report.issues)
    assert checks["not_null"].observed == 1
    assert checks["range"].observed == 2           # 7 and 0
    assert checks["accepted_values"].observed == 1  # "Z"
    assert checks["null_ratio"].severity == fv.SEVERITY_WARN
    assert checks["missing_column"].feature == "missing_col"
    assert checks["unique_key"].observed == 1
    assert report.has_errors
    with pytest.raises(DataQualityError) as err:
        report.raise_for_errors()
    assert err.value.rule_id.startswith("FEATURE_")
    assert report.summary()["errors"] == len(report.errors)


def test_validate_empty_frame_warns(spark):
    report = fv.validate_feature_frame(_frame(spark, []), SPECS, table="t")
    assert report.row_count == 0
    assert [i.check for i in report.issues] == ["row_count"]
    assert not report.has_errors


def test_validate_accepts_dict_specs(spark):
    specs = [{"name": "score", "data_type": "int", "min_value": 1, "max_value": 3}]
    report = fv.validate_feature_frame(_frame(spark, [(1, 4, "A")]), specs)
    assert [i.check for i in report.issues] == ["range"]


def test_compare_profiles():
    reference = {"a": {"null_pct": 1.0, "mean": 10.0}, "b": {"null_pct": 0.0, "mean": 0.0}}
    current = {"a": {"null_pct": 20.0, "mean": 20.0}, "b": {"null_pct": 0.0, "mean": 5.0}, "c": {"mean": 1.0}}
    issues = fv.compare_profiles(reference, current)
    assert sorted(i.check for i in issues) == ["mean_shift", "null_shift"]


def test_spark_column_psi_matches_python(spark):
    ref = [(float(i),) for i in range(200)]
    cur = [(float(i),) for i in range(100, 300)]
    ref_df = spark.createDataFrame(ref, "x double")
    cur_df = spark.createDataFrame(cur, "x double")
    spark_psi = fv.spark_column_psi(ref_df, cur_df, "x", bins=5, relative_error=0.0)
    python_psi = fv.population_stability_index([r[0] for r in ref], [c[0] for c in cur], bins=5)
    assert spark_psi == pytest.approx(python_psi, rel=0.1)
    assert fv.spark_column_psi(ref_df, ref_df, "x", bins=5, relative_error=0.0) == pytest.approx(0.0, abs=1e-9)
