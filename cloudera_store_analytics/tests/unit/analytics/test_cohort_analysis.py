"""Tests for store_analytics.analytics.cohort_analysis."""
import datetime
from decimal import Decimal

import pytest

from store_analytics.analytics import cohort_analysis as ca
from store_analytics.common.constants import STATUS_SUCCESS
from store_analytics.common.exceptions import ConfigError, PartitionNotFoundError
from store_analytics.common.table_registry import Tables

from sa_testkit.spark_helpers import rows_as_dicts, stub_job_io, table_df

RUN_DATE = datetime.date(2023, 11, 5)
MONTHS = ["2023-%02d" % m for m in range(1, 11)]
PARAMS = {"first_cohort": "2023-01", "compare_month": "2023-03", "min_cohort_size": "1"}


def history_rows(sk, cohort, months_active):
    start = MONTHS.index(cohort) if cohort in MONTHS else 0
    rows = []
    for offset, active in enumerate(months_active):
        rows.append({"customer_sk": sk, "loyalty_id": "L%09d" % sk, "cohort_month": cohort,
                     "months_active": active, "cumulative_net_amt": Decimal("10.00") * active,
                     "snapshot_month": MONTHS[start + offset]})
    return rows


@pytest.fixture
def inputs(spark):
    history = (history_rows(1, "2023-01", [1, 1, 2, 3, 3, 3, 4, 4, 4, 5])
               + history_rows(2, "2023-01", [1] * 10)
               + history_rows(3, "2023-04", [1, 2, 2, 2, 2, 2, 2])
               # left-censored cohort before first_cohort
               + [{"customer_sk": 4, "loyalty_id": "L000000004", "cohort_month": "2022-12", "months_active": 2,
                   "cumulative_net_amt": Decimal("5.00"), "snapshot_month": "2023-01"}])
    customers = [
        {"customer_sk": 1, "loyalty_id": "L000000001", "preferred_store_id": "S0101",
         "address": {"line1": "x", "city": "Port Alder", "region_cd": "R01", "postal_cd": "1", "country_cd": "US"}},
        {"customer_sk": 2, "loyalty_id": "L000000002", "preferred_store_id": "S0104", "address": None},
        {"customer_sk": 3, "loyalty_id": "L000000003", "preferred_store_id": None,
         "address": {"line1": "y", "city": "Seabright", "region_cd": "R04", "postal_cd": "2", "country_cd": "CA"}},
    ]
    return {
        Tables.FEAT_CUSTOMER_LTV_HISTORY: table_df(spark, Tables.FEAT_CUSTOMER_LTV_HISTORY, history),
        Tables.V_CUSTOMER_CURRENT: table_df(spark, Tables.V_CUSTOMER_CURRENT, customers),
        Tables.DIM_STORE: table_df(spark, Tables.DIM_STORE, [{"store_sk": 4, "store_id": "S0104", "region_cd": "R02"},
                                                             {"store_sk": 1, "store_id": "S0101", "region_cd": "R01"}]),
    }


def test_last_complete_month():
    assert ca.last_complete_month(RUN_DATE) == "2023-10"
    assert ca.last_complete_month(datetime.date(2024, 1, 15)) == "2023-12"


def test_monthly_activity_flags(spark, inputs):
    activity = ca.monthly_activity(inputs[Tables.FEAT_CUSTOMER_LTV_HISTORY], "2023-01", "2023-10")
    first = [(r["months_since_first_purchase"], r["is_active"])
             for r in rows_as_dicts(activity.where("customer_sk = 1"), order_by=["snapshot_month"])]
    assert [k for k, active in first if active] == [0, 2, 3, 6, 9]
    assert activity.where("customer_sk = 4").count() == 0


def test_retention_matrix_by_region_and_chain(spark, inputs):
    activity = ca.attach_region(ca.monthly_activity(inputs[Tables.FEAT_CUSTOMER_LTV_HISTORY], "2023-01", "2023-10"),
                                inputs[Tables.V_CUSTOMER_CURRENT], inputs[Tables.DIM_STORE])
    matrix = dict(((r["cohort_month"], r["region_cd"], r["months_since_first_purchase"]), r)
                  for r in rows_as_dicts(ca.retention_matrix(activity, max_k=12)))
    assert matrix[("2023-01", "ALL", 0)]["cohort_size"] == 2
    assert matrix[("2023-01", "ALL", 0)]["retention_pct"] == pytest.approx(100.0)
    assert matrix[("2023-01", "ALL", 1)]["retention_pct"] == pytest.approx(0.0)
    assert matrix[("2023-01", "ALL", 2)]["retention_pct"] == pytest.approx(50.0)
    assert matrix[("2023-01", "R02", 0)]["cohort_size"] == 1            # region through the preferred store
    assert matrix[("2023-04", "R04", 1)]["retention_pct"] == pytest.approx(100.0)
    assert ("2023-04", "ALL", 7) not in matrix


def test_average_curves_and_decay_fit():
    rows = [{"region_cd": "ALL", "cohort_month": "2023-01", "months_since_first_purchase": 1, "cohort_size": 100,
             "active_customers": 40, "retention_pct": 40.0},
            {"region_cd": "ALL", "cohort_month": "2023-02", "months_since_first_purchase": 1, "cohort_size": 300,
             "active_customers": 60, "retention_pct": 20.0},
            {"region_cd": "ALL", "cohort_month": "2023-05", "months_since_first_purchase": 1, "cohort_size": 10,
             "active_customers": 9, "retention_pct": 90.0},
            {"region_cd": "R01", "cohort_month": "2023-01", "months_since_first_purchase": 1, "cohort_size": 50,
             "active_customers": 5, "retention_pct": 10.0}]
    curves = ca.average_curves(rows, "2023-04", min_cohort_size=50)
    assert curves == [("PRE", 1, 2, 400, 30.0, 25.0)]
    fit = ca.fit_decay([(k, 40.0 * 0.9 ** (k - 3)) for k in range(3, 13)] + [(1, 99.0)])
    assert fit["monthly_decay"] == pytest.approx(0.9)
    assert fit["r_from_pct"] == pytest.approx(40.0)
    assert fit["annual_decay"] == pytest.approx(0.9 ** 12, abs=1e-4)
    assert ca.fit_decay([(3, 40.0), (4, 30.0)]) is None


def test_job_exports_matrix_curves_and_summary(spark, job_config, inputs):
    job = ca.CohortAnalysisJob(spark, job_config, RUN_DATE, params=PARAMS)
    stub_job_io(job, inputs)
    exports = {}
    job.write_export = lambda df, name: exports.__setitem__(name, rows_as_dicts(df))
    job.write_summary = lambda payload: exports.__setitem__("summary", dict(payload))
    result = job.run(raise_on_failure=True)
    assert result.status == STATUS_SUCCESS, result.error
    assert result.metrics["snapshot_month"] == "2023-10"
    assert result.metrics["cohorts"] == 2 and result.metrics["customers"] == 3
    assert set(exports) == {"matrix", "curves", "summary"}
    groups = set(row["cohort_group"] for row in exports["curves"])
    assert groups == {"PRE", "POST"}
    assert exports["summary"]["retention_gap_m1_pp"] == pytest.approx(100.0)
    assert exports["summary"]["compare_month"] == "2023-03"
    assert exports["summary"]["region_gaps_pp"]["M1"] == {"R01": -33.33, "R02": -33.33, "R04": 66.67}
    assert result.metrics["weakest_region"] == "R02"
    assert result.metrics["weakest_region_gap_m3_pp"] == pytest.approx(-33.33)


def test_dry_run_computes_without_exporting(spark, job_config, inputs):
    job = ca.CohortAnalysisJob(spark, job_config, RUN_DATE, dry_run=True, params=PARAMS)
    stub_job_io(job, inputs)
    written = []
    import store_analytics.common.hdfs_utils as hdfs_utils
    original = hdfs_utils.HdfsClient.write_text

    def recording(self, path, text, overwrite=True):
        written.append(path)
        return original(self, path, text, overwrite)

    hdfs_utils.HdfsClient.write_text = recording
    try:
        result = job.run(raise_on_failure=True)
    finally:
        hdfs_utils.HdfsClient.write_text = original
    assert result.status == STATUS_SUCCESS
    assert written == ["/data/synthmart/exports/cohort_retention/20231105/summary.json"]


def test_missing_snapshot_month_fails(spark, job_config, inputs):
    job = ca.CohortAnalysisJob(spark, job_config, datetime.date(2023, 12, 5), params=PARAMS)
    stub_job_io(job, inputs)
    with pytest.raises(PartitionNotFoundError):
        job.run(raise_on_failure=True)


def test_invalid_month_parameter(spark, job_config):
    job = ca.CohortAnalysisJob(spark, job_config, RUN_DATE, params={"first_cohort": "July 2019"})
    with pytest.raises(ConfigError):
        job.settings()
