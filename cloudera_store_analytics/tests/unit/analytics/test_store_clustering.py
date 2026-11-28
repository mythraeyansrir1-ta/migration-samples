"""Tests for store_analytics.analytics.store_clustering."""
import json
import math

import pytest

from store_analytics.analytics import store_clustering as sc
from store_analytics.common.constants import STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import create_df, rows_as_dicts, stub_job_io, table_df

#: six well separated store profiles (net_sales, comp, txn, ticket, upt, margin, loyalty, spsf, return)
PROFILES = {
    "HYPER_DESTINATION": (6100000, 1.9, 131000, 46.4, 9.8, 28.2, 58.3, 41.2, 6.9),
    "SUBURBAN_FAMILY": (3400000, 3.1, 96000, 35.3, 7.4, 29.6, 66.8, 48.7, 6.1),
    "URBAN_CONVENIENCE": (1460000, 4.9, 78000, 18.7, 3.4, 33.5, 49.1, 69.9, 3.1),
    "VALUE_RURAL": (1780000, 0.4, 52900, 33.7, 8.0, 27.0, 61.8, 32.2, 5.0),
    "PREMIUM_METRO": (2910000, 5.4, 61300, 47.5, 5.8, 34.9, 71.1, 62.5, 7.9),
    "LOW_VOLUME_EXPRESS": (628000, 2.0, 33000, 19.0, 3.1, 32.7, 44.3, 37.4, 2.8),
}
FORMATS = {"HYPER_DESTINATION": "HYPER", "SUBURBAN_FAMILY": "SUPER", "URBAN_CONVENIENCE": "EXPRESS",
           "VALUE_RURAL": "SUPER", "PREMIUM_METRO": "SUPER", "LOW_VOLUME_EXPRESS": "EXPRESS"}
FEATURE_DDL = "store_id STRING, profile STRING, " + ", ".join("%s DOUBLE" % c for c in sc.DEFAULT_CLUSTER_FEATURES)


def store_rows(per_profile=5):
    rows, n = [], 0
    for profile, values in sorted(PROFILES.items()):
        for i in range(per_profile):
            n += 1
            jitter = 1.0 + 0.015 * ((i % 5) - 2)
            row = {"store_id": "S%04d" % (200 + n), "profile": profile}
            row.update(dict((c, v * jitter) for c, v in zip(sc.DEFAULT_CLUSTER_FEATURES, values)))
            rows.append(row)
    return rows


@pytest.fixture(scope="module")
def stores_df(spark):
    return create_df(spark, store_rows(), FEATURE_DDL)


# -- the model ------------------------------------------------------------------------------
def simple_payload():
    return {"model_name": sc.MODEL_NAME, "version": "2024.02", "k": 2, "features": ["a", "b"],
            "transform": {"log1p": ["a"], "mean": [math.log1p(100.0), 10.0], "std": [1.0, 5.0]},
            "centroids": [[-1.0, 0.0], [1.0, 0.0]], "labels": {"0": "SMALL", "1": "LARGE"}}


def test_cluster_model_transform_and_assign():
    model = sc.ClusterModel.from_payload(simple_payload())
    assert model.k == 2
    assert model.transform_values([100.0, 15.0]) == pytest.approx([0.0, 1.0])
    assert model.assign({"a": 20.0, "b": 10.0}) == (0, "SMALL")
    assert model.assign({"a": 2000.0, "b": 10.0}) == (1, "LARGE")
    # missing values sit on the training mean
    assert model.transform_values([None, float("nan")]) == [0.0, 0.0]
    # ties go to the lower id
    assert model.assign([100.0, 10.0])[0] == 0


def test_payload_round_trip_and_json():
    model = sc.ClusterModel.from_payload(json.dumps(simple_payload()))
    payload = model.to_payload(run_id="r1")
    assert payload["features"] == ["a", "b"]
    assert payload["labels"] == {"0": "SMALL", "1": "LARGE"}
    assert payload["run_id"] == "r1"
    again = sc.ClusterModel.from_payload(payload)
    assert again.centroids == model.centroids


def test_cluster_model_validation_and_default_labels():
    with pytest.raises(ValueError):
        sc.ClusterModel(["a", "b"], [[1.0]])
    with pytest.raises(ValueError):
        sc.ClusterModel(["a"], [])
    six = sc.ClusterModel(["a"], [[float(i)] for i in range(6)])
    assert list(six.labels.values()) == list(sc.CLUSTER_LABELS.values())
    three = sc.ClusterModel(["a"], [[0.0], [1.0], [2.0]])
    assert three.labels[2] == "CLUSTER_2"
    with pytest.raises(ValueError):
        sc.ClusterModel.from_payload({"centroids": [[1.0]]})


def test_reordered_moves_centroids_and_labels():
    model = sc.ClusterModel(["a"], [[0.0], [5.0], [9.0]], labels={0: "X", 1: "Y", 2: "Z"})
    moved = model.reordered({0: 2, 1: 0, 2: 1})
    assert moved.centroids == [[5.0], [9.0], [0.0]]
    assert moved.labels == {0: "Y", 1: "Z", 2: "X"}
    with pytest.raises(ValueError):
        model.reordered({0: 0, 1: 0, 2: 1})


def test_canonical_cluster_order_recognises_profiles():
    features = list(sc.DEFAULT_CLUSTER_FEATURES)
    index = dict((f, i) for i, f in enumerate(features))

    def center(**values):
        row = [0.0] * len(features)
        for name, value in values.items():
            row[index[name]] = value
        return row

    centers = [center(net_sales_amt=0.3, sales_per_sqft=1.5, units_per_txn=-1.0),     # urban
               center(net_sales_amt=2.0),                                              # hyper
               center(net_sales_amt=-1.5),                                             # low volume
               center(net_sales_amt=0.6, avg_ticket=1.4, margin_pct=1.0),              # premium
               center(net_sales_amt=0.8),                                              # suburban
               center(net_sales_amt=0.1, avg_ticket=-0.2)]                             # rural
    assert sc.canonical_cluster_order(centers, features) == {1: 0, 4: 1, 0: 2, 5: 3, 3: 4, 2: 5}
    assert sc.canonical_cluster_order([[1.0], [3.0], [2.0]], ["net_sales_amt"]) == {1: 0, 2: 1, 0: 2}


def test_align_cluster_ids():
    new = [("S1", 0), ("S2", 0), ("S3", 1), ("S4", 2), ("S5", 2)]
    old = [("S1", 1), ("S2", 1), ("S3", 0), ("S4", 0), ("S9", 2)]
    mapping, kept, compared = sc.align_cluster_ids(new, old, 3)
    assert mapping == {0: 1, 1: 0, 2: 2}
    assert compared == 4
    assert kept == 3


# -- assignment ---------------------------------------------------------------------------------
def test_assign_with_published_payload(spark):
    df = create_df(spark, [{"store_id": "S1", "a": 20.0, "b": 10.0}, {"store_id": "S2", "a": 5000.0, "b": 9.0},
                           {"store_id": "S3", "a": None, "b": 30.0}], "store_id STRING, a DOUBLE, b DOUBLE")
    out = rows_as_dicts(sc.assign_store_clusters(spark, df, feature_cols=["a", "b"], k=2,
                                                 centroids=simple_payload()), order_by="store_id")
    assert [(r["store_cluster_id"], r["cluster_label"]) for r in out] == [(0, "SMALL"), (1, "LARGE"), (0, "SMALL")]
    assert set(out[0]) >= {"store_id", "a", "b", "store_cluster_id", "cluster_label"}


def test_assign_with_wrapped_and_bare_centroids(spark, stores_df):
    features = ["net_sales_amt", "avg_ticket"]
    wrapped = {"centroids": [[1.0, 1.0], [-1.0, -1.0]]}
    out = rows_as_dicts(sc.assign_store_clusters(spark, stores_df, feature_cols=features, k=2, centroids=wrapped))
    by_profile = dict((r["profile"], r["store_cluster_id"]) for r in out)
    assert by_profile["HYPER_DESTINATION"] == 0
    assert by_profile["LOW_VOLUME_EXPRESS"] == 1
    assert out[0]["cluster_label"] in ("CLUSTER_0", "CLUSTER_1")
    # a 9-dimensional centroid list cannot be used with 6 features -> caller refits
    with pytest.raises(ValueError):
        sc.assign_store_clusters(spark, stores_df, feature_cols=list(sc.DEFAULT_CLUSTER_FEATURES)[:6], k=6,
                                 centroids=[[0.0] * 9 for _ in range(6)])


def test_refit_finds_the_six_profiles(spark, stores_df):
    out = rows_as_dicts(sc.assign_store_clusters(spark, stores_df, k=6, seed=42))
    labels = {}
    for row in out:
        labels.setdefault(row["profile"], set()).add((row["store_cluster_id"], row["cluster_label"]))
    assert all(len(v) == 1 for v in labels.values())
    for profile, assigned in labels.items():
        cluster_id, label = next(iter(assigned))
        assert label == profile
        assert sc.CLUSTER_LABELS[cluster_id] == profile


def test_trained_model_reassigns_identically(spark, stores_df):
    assigned, model, stats = sc.train_store_clusters(spark, stores_df, k=6, seed=7)
    assert stats["rows"] == 30 and stats["k"] == 6
    assert sorted(stats["cluster_sizes"].values()) == [5] * 6
    again = sc.assign_store_clusters(spark, stores_df, k=6, centroids=model.to_payload())
    first = dict((r["store_id"], r["store_cluster_id"]) for r in rows_as_dicts(assigned))
    second = dict((r["store_id"], r["store_cluster_id"]) for r in rows_as_dicts(again))
    assert first == second
    profiles = rows_as_dicts(sc.cluster_profiles(assigned))
    assert [p["stores"] for p in profiles] == [5] * 6


def test_train_rejects_too_few_stores_and_missing_features(spark, stores_df):
    with pytest.raises(ValueError):
        sc.train_store_clusters(spark, stores_df.limit(3), k=6)
    with pytest.raises(ValueError):
        sc.assign_store_clusters(spark, stores_df.drop("margin_pct"), k=6)


# -- training job -------------------------------------------------------------------------------
PERIODS = ("FY2023P10", "FY2023P11")


def job_tables(spark):
    perf_rows, store_rows_ = [], []
    for row in store_rows():
        for period in PERIODS:
            perf = dict((c, row[c]) for c in sc.DEFAULT_CLUSTER_FEATURES)
            perf["txn_count"] = int(round(perf["txn_count"]))
            perf.update({"store_id": row["store_id"], "fiscal_period_id": period})
            if row["store_id"] == "S0201" and period == "FY2023P10":
                perf["comp_sales_growth_pct"] = None       # not yet comparable -> format median
            perf_rows.append(perf)
        store_rows_.append({"store_id": row["store_id"], "store_format": FORMATS[row["profile"]],
                            "region_cd": "R01", "is_active": True})
    perf_rows.append({"store_id": "S0900", "fiscal_period_id": "FY2023P11", "net_sales_amt": 9e7})
    store_rows_.append({"store_id": "S0900", "store_format": "ONLINE_DC", "region_cd": "ONL", "is_active": True})
    return {Tables.FEAT_STORE_PERFORMANCE: table_df(spark, Tables.FEAT_STORE_PERFORMANCE, perf_rows),
            Tables.DIM_STORE: table_df(spark, Tables.DIM_STORE, store_rows_)}


def run_job(spark, job_config, **params):
    import datetime
    base = {"periods": ",".join(PERIODS), "min_periods": "2"}
    base.update(params)
    job = sc.StoreClusteringJob(spark, job_config, datetime.date(2024, 1, 15), params=base)
    captured = stub_job_io(job, job_tables(spark))
    return job, job.run(), captured


def test_training_job_publishes_centroids(spark, job_config, fake_hdfs):
    job, result, captured = run_job(spark, job_config, version="2024.01")
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["stores"] == 30                  # S0900 excluded
    assert result.metrics["smallest_cluster"] == 5
    assert result.metrics["stability_pct"] is None         # champion 2024.02 not on (fake) HDFS
    assert captured.tables_written() == []
    model_dir = job.paths.model_dir(sc.MODEL_NAME, "2024.01")
    payload = json.loads(fake_hdfs.read_file(model_dir + "/centroids.json"))
    assert payload["k"] == 6
    assert payload["features"] == list(sc.DEFAULT_CLUSTER_FEATURES)
    assert payload["trained_on"]["periods"] == list(PERIODS)
    assert payload["labels"]["0"] == "HYPER_DESTINATION"
    manifest = json.loads(fake_hdfs.read_file(model_dir + "/manifest.json"))
    assert manifest["artifact_type"] == "centroids_json"
    assignments = fake_hdfs.read_file(model_dir + "/assignments.csv").splitlines()
    assert assignments[0] == "store_id,store_cluster_id" and len(assignments) == 31


def test_training_job_aligns_with_champion(spark, job_config, fake_hdfs):
    job, first, _ = run_job(spark, job_config, version="2024.01")
    assert first.status == STATUS_SUCCESS, first.error
    published = fake_hdfs.read_file(job.paths.model_artifact(sc.MODEL_NAME, "2024.01", "centroids.json"))
    # publish the same clusters as champion 2024.02 but with ids rotated by one
    champion = sc.ClusterModel.from_payload(published).reordered(dict((i, (i + 1) % 6) for i in range(6)))
    fake_hdfs.write_file(job.paths.model_artifact(sc.MODEL_NAME, "2024.02", "centroids.json"),
                         json.dumps(champion.to_payload()))
    job2, second, _ = run_job(spark, job_config, version="2024.03")
    assert second.status == STATUS_SUCCESS, second.error
    assert second.metrics["stability_pct"] == 100.0
    payload = json.loads(fake_hdfs.read_file(job2.paths.model_artifact(sc.MODEL_NAME, "2024.03", "centroids.json")))
    assert payload["labels"] == champion.to_payload()["labels"]
    assert payload["id_mapping_from"] == "2024.02"


def test_training_job_refuses_to_overwrite_champion(spark, job_config, fake_hdfs):
    _, result, _ = run_job(spark, job_config, version="2024.02")
    assert result.status == "FAILED"
    assert "champion" in result.error


def test_training_job_skips_with_too_few_stores(spark, job_config, fake_hdfs):
    _, result, _ = run_job(spark, job_config, version="2024.01", k="40")
    assert result.status == STATUS_SKIPPED
