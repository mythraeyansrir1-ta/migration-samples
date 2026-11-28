"""Tests for store_analytics.features.store_performance_features (store clustering is mocked)."""
import datetime
import json
import sys
import types
from decimal import Decimal

import pytest

from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SKIPPED
from store_analytics.common.table_registry import Tables
from store_analytics.features import store_performance_features as spf
from store_analytics.features.feature_definitions import STORE_CLUSTER_FEATURES

from sa_testkit.builders import dim_store_df
from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

D = datetime.date
PERIOD_END = D(2024, 2, 3)       # last day of FY2023 P12


def txn(txn_id, store_id, sale_dt, net, margin, units, loyalty_id=None, is_return=False):
    return {"txn_id": txn_id, "store_id": store_id, "loyalty_id": loyalty_id, "unit_count": units,
            "gross_amt": Decimal(str(abs(net))), "net_amt_usd": Decimal(str(net)), "margin_amt": Decimal(str(margin)),
            "is_return_txn": is_return, "sale_dt": sale_dt}


@pytest.fixture
def tables(spark):
    txns = table_df(spark, Tables.FACT_SALES_TXN, [
        txn("T1", "S0101", "2024-01-15", 100, 30, 3, loyalty_id="L000100200"),
        txn("T2", "S0101", "2024-01-20", 50, 10, 1),
        txn("T3", "S0101", "2024-01-21", -20, -5, -1, loyalty_id="L000100200", is_return=True),
        txn("T4", "S0112", "2024-02-01", 40, 8, 2, loyalty_id="L000100217"),
        # last year (2023-01-01 .. 2023-02-04)
        txn("LY1", "S0101", "2023-01-16", 100, 25, 2),
        txn("LY2", "S0112", "2023-01-16", 999, 1, 1),
        # outside both windows
        txn("X1", "S0101", "2023-12-30", 5000, 1, 1),
    ])
    returns = table_df(spark, Tables.FACT_RETURNS, [
        {"return_id": "RTN1", "store_id": "S0101", "refund_amt_usd": Decimal("-15.00"), "return_dt": "2024-01-21"}])
    inventory = table_df(spark, Tables.FACT_INVENTORY_DAILY, [
        {"store_id": "S0101", "sku_id": "SKU0000101", "is_stockout": True, "snapshot_dt": "2024-01-15"},
        {"store_id": "S0101", "sku_id": "SKU0000101", "is_stockout": False, "snapshot_dt": "2024-01-16"},
        {"store_id": "S0101", "sku_id": "SKU0000104", "is_stockout": False, "snapshot_dt": "2024-01-15"},
        {"store_id": "S0101", "sku_id": "SKU0000104", "is_stockout": False, "snapshot_dt": "2024-01-16"}])
    prior = table_df(spark, Tables.FEAT_STORE_PERFORMANCE, [
        {"store_sk": 1, "store_id": "S0101", "store_cluster_id": 4, "cluster_label": "URBAN_HYPER",
         "fiscal_period_id": "FY2023P11"},
        {"store_sk": 12, "store_id": "S0112", "store_cluster_id": 2, "cluster_label": "SMALL_FORMAT",
         "fiscal_period_id": "FY2023P11"}])
    return {Tables.FACT_SALES_TXN: txns, Tables.FACT_RETURNS: returns, Tables.FACT_INVENTORY_DAILY: inventory,
            Tables.DIM_STORE: dim_store_df(spark), Tables.FEAT_STORE_PERFORMANCE: prior}


@pytest.fixture
def clustering(monkeypatch):
    """Stand-in for analytics.store_clustering recording its calls."""
    from pyspark.sql import functions as F
    module = types.ModuleType(spf.CLUSTERING_MODULE)
    module.calls = []
    module.fail_with = None

    def assign_store_clusters(spark, features_df, feature_cols=None, k=6, seed=42, centroids=None):
        module.calls.append({"feature_cols": feature_cols, "k": k, "seed": seed, "centroids": centroids,
                             "columns": features_df.columns})
        if module.fail_with is not None and (centroids is not None or module.fail_with == "always"):
            raise RuntimeError("kmeans exploded")
        cluster = F.when(F.col("store_id") == "S0101", F.lit(0)).otherwise(F.lit(1))
        return (features_df.withColumn("store_cluster_id", cluster.cast("int"))
                .withColumn("cluster_label", F.concat(F.lit("CLUSTER_"), cluster.cast("string"))))

    module.assign_store_clusters = assign_store_clusters
    monkeypatch.setitem(sys.modules, spf.CLUSTERING_MODULE, module)
    return module


def _job(spark, config, tables, run_date=PERIOD_END, **params):
    config = config.with_overrides({"features.write_metadata": False})
    job = spf.StorePerformanceFeaturesJob(spark, config, run_date, params=params)
    return job, stub_job_io(job, tables)


def test_period_window():
    start, end, ly_start, ly_end = spf.period_window("FY2023P12")
    assert (start, end) == (D(2023, 12, 31), D(2024, 2, 3))
    assert (ly_start, ly_end) == (D(2023, 1, 1), D(2023, 2, 4))
    assert (end - start) == (ly_end - ly_start)


def test_skips_when_not_period_end(spark, job_config, tables, clustering):
    job, captured = _job(spark, job_config, tables, run_date=D(2024, 1, 15))
    assert job.execute()["status"] == STATUS_SKIPPED
    assert not captured and not clustering.calls


def test_metrics_and_refit_clusters(spark, job_config, tables, clustering):
    job, captured = _job(spark, job_config, tables)
    metrics = job.execute()
    assert metrics["partition"] == "FY2023P12"
    rows = dict((r["store_id"], r) for r in rows_as_dicts(captured[Tables.FEAT_STORE_PERFORMANCE]))
    assert set(rows) == {"S0101", "S0112"}
    hyper = rows["S0101"]
    assert hyper["net_sales_amt"] == Decimal("130.00")
    assert hyper["comp_sales_growth_pct"] == Decimal("30.0000")
    assert hyper["txn_count"] == 2
    assert hyper["avg_ticket"] == Decimal("75.00")
    assert hyper["units_per_txn"] == Decimal("2.0000")
    assert hyper["margin_pct"] == Decimal("26.9231")
    assert hyper["return_rate"] == Decimal("10.0000")
    assert hyper["stockout_rate"] == Decimal("25.0000")
    assert hyper["loyalty_penetration_pct"] == Decimal("50.0000")
    assert hyper["sales_per_sqft"] == Decimal("0.0007")
    assert hyper["store_cluster_id"] == 0 and hyper["cluster_label"] == "CLUSTER_0"
    assert hyper["fiscal_period_id"] == "FY2023P12"
    assert hyper["store_sk"] == 1

    small = rows["S0112"]
    assert small["comp_sales_growth_pct"] is None        # opened 2023-09-10, not comparable
    assert small["return_rate"] == Decimal("0.0000")
    assert small["stockout_rate"] is None
    assert small["loyalty_penetration_pct"] == Decimal("100.0000")

    assert job.cluster_mode == "refit"
    call = clustering.calls[-1]
    assert call["centroids"] is None and call["k"] == 6 and call["seed"] == 42
    assert call["feature_cols"] == list(spf.STORE_CLUSTER_FEATURES)
    assert job.metadata_extra()["period"]["ly_start"] == "2023-01-01"


def test_published_centroids_are_used(spark, job_config, tables, clustering, fake_hdfs):
    centroids = [[1.0] * 9, [2.0] * 9]
    payload = {"k": 2, "features": list(STORE_CLUSTER_FEATURES), "centroids": centroids}
    path = "/data/synthmart/models/store_clustering_kmeans/2024.02/centroids.json"
    fake_hdfs.write_file(path, json.dumps(payload))
    config = job_config.with_overrides({"models.store_clustering_kmeans.champion_version": "2024.02",
                                        "models.store_clustering_kmeans.k": 2})
    job, captured = _job(spark, config, tables)
    job.execute()
    assert job.cluster_mode == "centroids"
    assert job.cluster_model_version == "2024.02"
    # the whole published payload is passed on (feature names travel with the coordinates)
    assert clustering.calls[-1]["centroids"] == payload
    assert clustering.calls[-1]["k"] == 2


def test_centroid_failure_falls_back_to_refit(spark, job_config, tables, clustering, fake_hdfs):
    fake_hdfs.write_file("/data/synthmart/models/store_clustering_kmeans/2024.02/centroids.json", "[[0.0]]")
    config = job_config.with_overrides({"models.store_clustering_kmeans.champion_version": "2024.02"})
    clustering.fail_with = "centroids"
    job, captured = _job(spark, config, tables)
    job.execute()
    assert job.cluster_mode == "refit"
    assert [c["centroids"] for c in clustering.calls] == [[[0.0]], None]


def test_clustering_failure_carries_previous_period(spark, job_config, tables, clustering):
    clustering.fail_with = "always"
    job, captured = _job(spark, job_config, tables, refit_clusters="true")
    metrics = job.execute()
    assert metrics["status"] == STATUS_PARTIAL
    rows = dict((r["store_id"], r) for r in rows_as_dicts(captured[Tables.FEAT_STORE_PERFORMANCE]))
    assert rows["S0101"]["store_cluster_id"] == 4 and rows["S0101"]["cluster_label"] == "URBAN_HYPER"
    assert rows["S0112"]["store_cluster_id"] == 2
    assert "kmeans exploded" in job.metrics["cluster_error"]
    prior_read = [r for r in captured.reads if r[0] == Tables.FEAT_STORE_PERFORMANCE][0]
    assert "FY2023P11" in prior_read[1]


def test_explicit_period_parameter(spark, job_config, tables, clustering):
    job, captured = _job(spark, job_config, tables, run_date=D(2024, 1, 15), fiscal_period_id="FY2023P12")
    metrics = job.execute()
    assert metrics["partition"] == "FY2023P12"
    assert Tables.FEAT_STORE_PERFORMANCE in captured


def test_previous_period_id(spark, job_config, tables):
    job, _ = _job(spark, job_config, tables)
    assert job.previous_period_id("FY2024P01") == "FY2023P12"
    assert job.previous_period_id("FY2023P12") == "FY2023P11"


def test_no_sales_in_period_skips(spark, job_config, tables, clustering):
    tables[Tables.FACT_SALES_TXN] = table_df(spark, Tables.FACT_SALES_TXN, [])
    job, captured = _job(spark, job_config, tables)
    assert job.execute()["status"] == STATUS_SKIPPED
    assert not clustering.calls
