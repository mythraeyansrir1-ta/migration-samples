"""Unit tests for reporting.jdbc_report_publisher (JDBC reads/writes mocked)."""
import datetime

import pytest

from sa_testkit.spark_helpers import stub_job_io, table_df
from store_analytics.common import jdbc_utils
from store_analytics.common.exceptions import ConfigError
from store_analytics.common.table_registry import Tables
from store_analytics.reporting.jdbc_report_publisher import PUBLICATIONS, JdbcReportPublisherJob

pytestmark = pytest.mark.spark

RUN_DATE = datetime.date(2024, 1, 15)


def _customers(snapshot="2024-01-15", count=10, opted_out=(3, 7)):
    rows = []
    for n in range(1, count + 1):
        rows.append({"customer_sk": n, "loyalty_id": "L%09d" % n, "customer_ref": "CRM%08d" % n,
                     "age_band": "25-34", "region_cd": "R01", "preferred_store_id": "S0101", "loyalty_tier": "GOLD",
                     "rfm_segment": "LOYAL", "customer_segment": "VALUE_SEEKER_WITH_A_VERY_LONG_SEGMENT_NAME_X",
                     "preferred_channel": "STORE", "top_category_cd": "C1010", "churn_score": 0.2,
                     "churn_risk_band": "LOW", "propensity_top_category": "GROCERY", "propensity_top_score": 0.6,
                     "predicted_ltv_36m": 1500, "ltv_decile": 7, "points_balance": 900,
                     "marketing_opt_in": n not in opted_out, "next_best_action": "CROSS_SELL_CATEGORY",
                     "snapshot_dt": snapshot})
    return rows


def _recs(period="FY2023P12"):
    rows = []
    for cluster in (-1, 0):
        for rank in range(1, 13):
            rows.append({"store_cluster_id": cluster, "sku_id": "SKU0000101", "product_name": "Bananas",
                         "recommended_sku": "SKU%07d" % (200 + rank), "recommended_product_name": "Item %d" % rank,
                         "rec_rank": rank, "lift": 3.0 - rank * 0.1, "confidence": 0.3, "support": 0.01,
                         "same_category_flag": rank % 2 == 0, "period_id": period})
    return rows


class _JdbcRecorder(object):
    def __init__(self, current_counts=None, fail_count=False):
        self.writes = []
        self.reads = []
        self.current_counts = current_counts or {}
        self.fail_count = fail_count

    def read(self, spark, source_name, table_or_query, config, **kwargs):
        self.reads.append((source_name, table_or_query))
        if self.fail_count:
            raise RuntimeError("relation does not exist")
        table = table_or_query.rsplit(" ", 1)[-1]
        return spark.createDataFrame([(self.current_counts.get(table, 0),)], "row_count LONG")

    def write(self, df, source_name, table, config, mode="append", batch_size=None, truncate=False):
        self.writes.append({"source": source_name, "table": table, "mode": mode, "truncate": truncate,
                            "rows": [r.asDict() for r in df.collect()]})
        return {"table": table}


def _job(spark, job_config, monkeypatch, recorder, customers=None, recs=None, **params):
    monkeypatch.setattr(jdbc_utils, "read_jdbc_table", recorder.read)
    monkeypatch.setattr(jdbc_utils, "write_jdbc_table", recorder.write)
    job = JdbcReportPublisherJob(spark, job_config, RUN_DATE, params=params)
    stub_job_io(job, {
        Tables.MART_CUSTOMER_360: table_df(spark, Tables.MART_CUSTOMER_360, _customers() if customers is None
                                           else customers),
        Tables.MART_MARKET_BASKET_RECS: table_df(spark, Tables.MART_MARKET_BASKET_RECS, _recs() if recs is None
                                                 else recs),
    })
    return job


def test_publications_selection(spark, job_config, monkeypatch):
    job = _job(spark, job_config, monkeypatch, _JdbcRecorder())
    assert [p.name for p in job.publications()] == list(PUBLICATIONS)
    job.params["publications"] = "product_recommendations"
    assert [p.name for p in job.publications()] == ["product_recommendations"]
    job.params["publications"] = "nope"
    with pytest.raises(ConfigError):
        job.publications()


def test_publish_both(spark, job_config, monkeypatch):
    recorder = _JdbcRecorder(current_counts={"crm.customer_360_extract": 9, "ecom.product_recommendations": 20})
    result = _job(spark, job_config, monkeypatch, recorder,
                  customers=_customers() + _customers("2024-01-14", count=3)).run()
    assert result.status == "SUCCESS", result.error
    targets = [(w["table"], w["mode"], w["truncate"]) for w in recorder.writes]
    assert targets == [("crm.customer_360_extract", "overwrite", True), ("crm.publish_log", "append", False),
                       ("ecom.product_recommendations", "overwrite", True), ("crm.publish_log", "append", False)]
    extract = recorder.writes[0]["rows"]
    assert len(extract) == 8  # two customers without consent dropped
    assert {r["snapshot_dt"] for r in extract} == {"2024-01-15"}
    assert len(extract[0]["customer_segment"]) == 40
    assert extract[0]["publish_run_id"] == result.run_id
    recs = recorder.writes[2]["rows"]
    assert len(recs) == 20 and max(r["rec_rank"] for r in recs) == 10
    assert "recommended_name" in recs[0]
    assert result.metrics["customer_360_extract.rows"] == 8
    assert result.metrics["customer_360_extract.shrink_pct"] == pytest.approx(11.11, abs=0.01)
    log = recorder.writes[1]["rows"][0]
    assert log["publication"] == "customer_360_extract" and log["row_count"] == 8


def test_shrink_guard_blocks_one_publication(spark, job_config, monkeypatch):
    recorder = _JdbcRecorder(current_counts={"crm.customer_360_extract": 100})
    result = _job(spark, job_config, monkeypatch, recorder).run()
    assert result.status == "PARTIAL"
    assert "would shrink" in result.metrics["partial_reason"]
    assert [w["table"] for w in recorder.writes] == ["ecom.product_recommendations", "crm.publish_log"]
    recorder = _JdbcRecorder(current_counts={"crm.customer_360_extract": 100})
    result = _job(spark, job_config, monkeypatch, recorder, allow_shrink="true").run()
    assert result.status == "SUCCESS"


def test_duplicate_keys_rejected(spark, job_config, monkeypatch):
    duplicated = _customers(count=2, opted_out=()) + _customers(count=1, opted_out=())
    result = _job(spark, job_config, monkeypatch, _JdbcRecorder(), customers=duplicated,
                  publications="customer_360_extract").run()
    assert result.status == "FAILED"
    assert "duplicate key" in result.error


def test_count_failure_skips_shrink_check(spark, job_config, monkeypatch):
    recorder = _JdbcRecorder(fail_count=True)
    result = _job(spark, job_config, monkeypatch, recorder, publications="product_recommendations").run()
    assert result.status == "SUCCESS", result.error
    assert result.metrics["product_recommendations.previous_rows"] is None


def test_dry_run_writes_nothing(spark, job_config, monkeypatch):
    recorder = _JdbcRecorder()
    monkeypatch.setattr(jdbc_utils, "read_jdbc_table", recorder.read)
    monkeypatch.setattr(jdbc_utils, "write_jdbc_table", recorder.write)
    job = JdbcReportPublisherJob(spark, job_config, RUN_DATE, dry_run=True)
    stub_job_io(job, {Tables.MART_CUSTOMER_360: table_df(spark, Tables.MART_CUSTOMER_360, _customers()),
                      Tables.MART_MARKET_BASKET_RECS: table_df(spark, Tables.MART_MARKET_BASKET_RECS, _recs())})
    result = job.run()
    assert result.status == "SUCCESS", result.error
    assert recorder.writes == []
