"""Tests for store_analytics.analytics.market_basket_mart."""
import datetime
import json

import pytest

from store_analytics.analytics import market_basket_mart as mb
from store_analytics.common.constants import STATUS_PARTIAL, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables

from sa_testkit.fakes import RecordingSqlRunner
from sa_testkit.spark_helpers import create_df, table_df

RUN_DATE = datetime.date(2024, 1, 15)
SUMMARY_DDL = ("store_cluster_id INT, skus_with_recs BIGINT, rec_rows BIGINT, avg_lift DOUBLE, "
               "same_category_pct DOUBLE, full_lists BIGINT")


class RecordingHdfs(object):
    def __init__(self):
        self.files = {}

    def write_text(self, path, text, overwrite=True):
        self.files[path] = text
        return path


def pairs(spark, period_id="FY2023P11", clusters=(0, 1, -1), per_cluster=3):
    rows = []
    for cluster in clusters:
        for index in range(per_cluster):
            rows.append({"antecedent_sku": "SKU%07d" % (101 + index), "consequent_sku": "SKU0000132",
                         "store_cluster_id": cluster, "lift": 1.5 + index, "confidence": 0.1, "support": 0.01,
                         "pair_txn_count": 40, "period_id": period_id})
    return table_df(spark, Tables.FEAT_BASKET_AFFINITY_PAIRS, rows)


def recs(spark, period_id, cluster_skus):
    rows = []
    for cluster, skus in cluster_skus.items():
        for index in range(skus):
            rows.append({"store_cluster_id": cluster, "sku_id": "SKU%07d" % (101 + index),
                         "recommended_sku": "SKU0000132", "rec_rank": 1, "period_id": period_id})
    return table_df(spark, Tables.MART_MARKET_BASKET_RECS, rows)


def make_job(spark, job_config, summary_rows, existing=None, affinity=None, params=None, dry_run=False):
    job = mb.MarketBasketMartJob(spark, job_config, RUN_DATE, dry_run=dry_run, params=params)
    summary = create_df(spark, summary_rows, SUMMARY_DDL) if summary_rows is not None else None
    job.sql = RecordingSqlRunner(spark, job_config, results={mb.SQL_FILE: summary})
    hdfs = RecordingHdfs()
    job.hdfs_client = lambda: hdfs
    from sa_testkit.spark_helpers import stub_job_io
    tables = {
        Tables.FEAT_BASKET_AFFINITY_PAIRS: affinity if affinity is not None else pairs(spark),
        Tables.MART_MARKET_BASKET_RECS: existing if existing is not None else recs(spark, "FY2023P10", {0: 4, 1: 2}),
        Tables.V_PRODUCT_CURRENT: table_df(spark, Tables.V_PRODUCT_CURRENT, []),
    }
    stub_job_io(job, tables)
    return job, hdfs


def test_target_period_is_last_closed_period():
    assert mb.target_period_id(RUN_DATE) == "FY2023P11"
    assert mb.target_period_id(datetime.date(2024, 2, 4)) == "FY2023P12"
    assert mb.target_period_id(RUN_DATE, "FY2023P9") == "FY2023P09"
    assert mb.prior_period_id("FY2024P01") == "FY2023P12"


def test_coverage_problems():
    current = mb.summary_from_rows([
        {"store_cluster_id": 0, "skus_with_recs": 3, "rec_rows": 9, "avg_lift": 2.1, "same_category_pct": 10.0,
         "full_lists": 1},
        {"store_cluster_id": 1, "skus_with_recs": 1, "rec_rows": 2, "avg_lift": 1.9, "same_category_pct": 0.0,
         "full_lists": 0},
    ])
    problems = mb.coverage_problems(current, {0: 4, 1: 3, 2: 5, 3: 0})
    assert [p["store_cluster_id"] for p in problems] == [1, 2]
    assert problems[1]["skus_with_recs"] == 0


def test_job_runs_sql_and_allows_publication(spark, job_config):
    job, hdfs = make_job(spark, job_config, [(-1, 6, 40, 2.4, 12.5, 4), (0, 3, 20, 2.2, 10.0, 1),
                                             (1, 2, 12, 1.8, 8.0, 0)])
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    job.sql.assert_ran(mb.SQL_FILE, period_id="FY2023P11", min_lift="1.2000", top_n="10")
    assert result.metrics["period_id"] == "FY2023P11"
    assert result.metrics["clusters"] == 3 and result.metrics["skus_with_recs"] == 5
    assert result.metrics["publish"] is True
    (path, text), = hdfs.files.items()
    assert path == "/data/synthmart/exports/market_basket_recs/20240115/_PUBLISH_STATUS.json"
    status = json.loads(text)
    assert status["publish"] is True and status["period_id"] == "FY2023P11"
    assert [c["store_cluster_id"] for c in status["clusters"]] == [-1, 0, 1]


def test_coverage_drop_blocks_publication(spark, job_config):
    job, hdfs = make_job(spark, job_config, [(-1, 6, 40, 2.4, 12.5, 4), (0, 3, 20, 2.2, 10.0, 1)])
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_PARTIAL
    assert "cluster(s) 1" in result.metrics["partial_reason"]
    status = json.loads(list(hdfs.files.values())[0])
    assert status["publish"] is False
    assert status["coverage_problems"][0]["store_cluster_id"] == 1


@pytest.mark.parametrize("case", ["no_pairs", "already_built", "open_period"])
def test_job_skips(spark, job_config, case):
    kwargs = {}
    if case == "no_pairs":
        kwargs["affinity"] = pairs(spark, period_id="FY2023P10")
    elif case == "already_built":
        kwargs["existing"] = recs(spark, "FY2023P11", {0: 3})
    else:
        kwargs["params"] = {"period_id": "FY2023P12"}
    job, hdfs = make_job(spark, job_config, [(0, 3, 9, 2.0, 1.0, 0)], **kwargs)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SKIPPED
    assert job.sql.calls == [] and hdfs.files == {}


def test_force_rebuilds_existing_period(spark, job_config):
    existing = recs(spark, "FY2023P11", {0: 3}).unionByName(recs(spark, "FY2023P10", {0: 3}))
    job, _ = make_job(spark, job_config, [(0, 3, 9, 2.0, 1.0, 0)], existing=existing, params={"force": "true"})
    assert job.run(raise_on_failure=True).status == STATUS_SUCCESS
    assert job.sql.files_run() == [mb.SQL_FILE]


def test_dry_run_writes_no_status(spark, job_config):
    job, hdfs = make_job(spark, job_config, None, dry_run=True)
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS
    assert result.metrics["affinity_pairs"] == 9
    assert hdfs.files == {}


def test_invalid_settings(spark, job_config):
    job, _ = make_job(spark, job_config, [], params={"min_lift": "0.8"})
    with pytest.raises(ConfigError):
        job.settings()
    job, _ = make_job(spark, job_config, [], params={"top_n": "500"})
    with pytest.raises(ConfigError):
        job.settings()


def test_sql_file_renders_with_job_params(job_config, sql_root):
    runner = RecordingSqlRunner(config=job_config, sql_root=str(sql_root))
    text = runner.rendered(mb.SQL_FILE, {"period_id": "FY2023P11", "min_lift": "1.2000", "top_n": "10"})
    assert "PARTITION (period_id = 'FY2023P11')" in text
    assert "c.lift >= 1.2000" in text


def test_list_stability(spark):
    current = create_df(spark, [(0, "SKU0000101", "SKU0000132"), (0, "SKU0000101", "SKU0000137"),
                                (0, "SKU0000104", "SKU0000107"), (1, "SKU0000101", "SKU0000132")],
                        "store_cluster_id INT, sku_id STRING, recommended_sku STRING")
    prior = create_df(spark, [(0, "SKU0000101", "SKU0000132"), (0, "SKU0000104", "SKU0000112"),
                              (2, "SKU0000101", "SKU0000132")],
                      "store_cluster_id INT, sku_id STRING, recommended_sku STRING")
    result = mb.list_stability(current, prior)
    assert result == {"keys_compared": 2, "mean_jaccard": 0.25}
    assert mb.list_stability(current, prior.limit(0)) == {"keys_compared": 0, "mean_jaccard": None}
