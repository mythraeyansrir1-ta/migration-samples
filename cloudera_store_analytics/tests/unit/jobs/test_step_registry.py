"""Tests for store_analytics.jobs.step_registry (registry contract, StepRunner, GroupRunner)."""
import importlib

import pytest

from store_analytics.common.constants import STATUS_FAILED, STATUS_SKIPPED, STATUS_SUCCESS
from store_analytics.common.job_base import JobResult
from store_analytics.jobs import step_registry as sr

# the documented contract (BLUEPRINT section 9): (group, step) -> module:Class under store_analytics.
EXPECTED_TARGETS = {
    ("ingestion", "pos_transactions"): "ingestion.pos_ingest:PosTransactionsIngestJob",
    ("ingestion", "pos_line_items"): "ingestion.pos_ingest:PosLineItemsIngestJob",
    ("ingestion", "ecom_orders"): "ingestion.ecom_orders_ingest:EcomOrdersIngestJob",
    ("ingestion", "clickstream"): "ingestion.clickstream_ingest:ClickstreamIngestJob",
    ("ingestion", "customer_master"): "ingestion.customer_cdc_ingest:CustomerCdcIngestJob",
    ("ingestion", "loyalty_events"): "ingestion.loyalty_events_ingest:LoyaltyEventsIngestJob",
    ("ingestion", "product_catalog"): "ingestion.product_catalog_ingest:ProductCatalogIngestJob",
    ("ingestion", "price_history"): "ingestion.merch_supply_ingest:PriceHistoryIngestJob",
    ("ingestion", "shipments"): "ingestion.merch_supply_ingest:ShipmentsIngestJob",
    ("ingestion", "returns"): "ingestion.merch_supply_ingest:ReturnsIngestJob",
    ("ingestion", "inventory_snapshot"): "ingestion.inventory_snapshot_ingest:InventorySnapshotIngestJob",
    ("ingestion", "promotions"): "ingestion.promotions_ingest:PromotionsIngestJob",
    ("ingestion", "store_master"): "ingestion.jdbc_extracts:StoreMasterJdbcExtractJob",
    ("ingestion", "fx_rates"): "ingestion.jdbc_extracts:FxRatesJdbcExtractJob",
    ("ingestion", "crm_customer_full"): "ingestion.jdbc_extracts:CrmCustomerFullExtractJob",
    ("ingestion", "register_partitions"): "ingestion.raw_partition_register:RegisterRawPartitionsJob",
    ("staging", "pos_transactions"): "engineering.staging.stage_pos_transactions:StagePosTransactionsJob",
    ("staging", "pos_line_items"): "engineering.staging.stage_pos_line_items:StagePosLineItemsJob",
    ("staging", "ecom_orders"): "engineering.staging.stage_ecom_orders:StageEcomOrdersJob",
    ("staging", "clickstream"): "engineering.staging.stage_clickstream:StageClickstreamJob",
    ("staging", "customer_cdc"): "engineering.staging.stage_customer_cdc:StageCustomerCdcJob",
    ("staging", "loyalty_events"): "engineering.staging.stage_loyalty:StageLoyaltyEventsJob",
    ("staging", "product"): "engineering.staging.stage_product:StageProductJob",
    ("staging", "price_history"): "engineering.staging.stage_sql_driven:StagePriceHistoryJob",
    ("staging", "inventory_snapshot"): "engineering.staging.stage_sql_driven:StageInventorySnapshotJob",
    ("staging", "shipments"): "engineering.staging.stage_sql_driven:StageShipmentsJob",
    ("staging", "promotions"): "engineering.staging.stage_promotions:StagePromotionsJob",
    ("staging", "returns"): "engineering.staging.stage_returns:StageReturnsJob",
    ("core", "dim_date"): "engineering.core.dim_date_builder:DimDateBuildJob",
    ("core", "dim_store"): "engineering.core.dim_store_builder:DimStoreBuildJob",
    ("core", "dim_product"): "engineering.core.dim_product_scd2:DimProductScd2Job",
    ("core", "dim_customer"): "engineering.core.dim_customer_scd2:DimCustomerScd2Job",
    ("core", "dim_supplier"): "engineering.core.dim_supplier_builder:DimSupplierBuildJob",
    ("core", "dim_promotion"): "engineering.core.dim_promotion_builder:DimPromotionBuildJob",
    ("core", "fact_sales"): "engineering.core.fact_sales_builder:FactSalesBuildJob",
    ("core", "fact_returns"): "engineering.core.fact_returns_builder:FactReturnsBuildJob",
    ("core", "fact_inventory"): "engineering.core.fact_inventory_builder:FactInventoryBuildJob",
    ("core", "fact_loyalty_ledger"): "engineering.core.fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob",
    ("core", "web_sessions"): "engineering.core.web_sessionization:WebSessionizationJob",
    ("core", "price_promo_bridge"): "engineering.core.price_promo_bridge:PricePromoBridgeJob",
    ("features", "customer_rfm"): "features.customer_rfm:CustomerRfmJob",
    ("features", "customer_behavior"): "features.customer_behavior:CustomerBehaviorFeaturesJob",
    ("features", "customer_ltv_history"): "features.customer_ltv_history:CustomerLtvHistoryJob",
    ("features", "product_demand"): "features.product_demand_features:ProductDemandFeaturesJob",
    ("features", "store_performance"): "features.store_performance_features:StorePerformanceFeaturesJob",
    ("features", "basket_affinity"): "features.basket_affinity:BasketAffinityJob",
    ("features", "price_elasticity"): "features.price_elasticity:PriceElasticityJob",
    ("scoring", "churn"): "scoring.churn_scoring:ChurnScoringJob",
    ("scoring", "propensity"): "scoring.propensity_scoring:PropensityScoringJob",
    ("scoring", "propensity_legacy"): "scoring.legacy_mllib_scoring:LegacyMllibPropensityJob",
    ("scoring", "demand_forecast"): "scoring.demand_forecast_scoring:DemandForecastScoringJob",
    ("scoring", "champion_challenger"): "scoring.champion_challenger:ChampionChallengerJob",
    ("scoring", "publish_scores"): "scoring.score_publisher:ScorePublishJob",
    ("marts", "customer_360"): "analytics.customer_360_builder:Customer360BuildJob",
    ("marts", "inventory_health"): "analytics.inventory_health:InventoryHealthJob",
    ("marts", "promo_effectiveness"): "analytics.promo_effectiveness:PromoEffectivenessJob",
    ("marts", "market_basket"): "analytics.market_basket_mart:MarketBasketMartJob",
    ("marts", "exec_kpi"): "analytics.exec_kpi_builder:ExecKpiBuildJob",
    ("marts", "margin_analysis"): "analytics.margin_analysis:MarginAnalysisJob",
    ("marts", "cohort_analysis"): "analytics.cohort_analysis:CohortAnalysisJob",
    ("marts", "return_rate_analysis"): "analytics.return_rate_analysis:ReturnRateAnalysisJob",
    ("marts", "attribution"): "analytics.attribution_model:AttributionModelJob",
    ("marts", "store_clustering"): "analytics.store_clustering:StoreClusteringJob",
    ("marts", "replenishment"): "analytics.replenishment_analysis:ReplenishmentAnalysisJob",
    ("dq", "dq_checks"): "monitoring.dq_runner:DataQualityJob",
    ("dq", "reconciliation"): "monitoring.row_count_reconciler:RowCountReconciliationJob",
    ("dq", "sla"): "monitoring.sla_monitor:SlaMonitorJob",
    ("dq", "schema_drift"): "monitoring.schema_drift_detector:SchemaDriftJob",
    ("dq", "partition_health"): "monitoring.partition_health_checker:PartitionHealthJob",
    ("dq", "freshness"): "monitoring.partition_health_checker:DataFreshnessJob",
    ("dq", "model_drift"): "monitoring.model_drift_monitor:ModelDriftMonitorJob",
    ("dq", "job_metrics"): "monitoring.job_metrics_collector:JobMetricsJob",
    ("dq", "audit_report"): "monitoring.audit_report:AuditReportJob",
    ("reports", "daily_sales"): "reporting.daily_sales_report:DailySalesReportJob",
    ("reports", "weekly_category"): "reporting.weekly_category_report:WeeklyCategoryReportJob",
    ("reports", "exec_dashboard"): "reporting.exec_dashboard_export:ExecDashboardExportJob",
    ("reports", "tableau_refresh"): "reporting.exec_dashboard_export:TableauExtractRefreshJob",
    ("reports", "finance_margin"): "reporting.finance_margin_report:FinanceMarginReportJob",
    ("reports", "inventory_exceptions"): "reporting.inventory_exception_report:InventoryExceptionReportJob",
    ("reports", "promo"): "reporting.promo_report:PromoReportJob",
    ("reports", "customer_insights"): "reporting.customer_insights_report:CustomerInsightsReportJob",
    ("reports", "jdbc_publish"): "reporting.jdbc_report_publisher:JdbcReportPublisherJob",
    ("maintenance", "compaction"): "engineering.compaction_job:CompactionJob",
}

ALL_SPECS = list(sr.iter_steps())


def make_job_class(job_name, outcomes=None, calls=None, metrics=None):
    """Job double: records construction, returns the next status from ``outcomes``."""
    queue = list(outcomes or [STATUS_SUCCESS])

    class FakeJob(object):
        def __init__(self, spark, config, run_date, dry_run=False, params=None):
            self.params = dict(params or {})
            if calls is not None:
                calls.append((job_name, str(run_date), self.params, dry_run))

        def run(self, raise_on_failure=False):
            status = queue.pop(0) if len(queue) > 1 else queue[0]
            error = None if status != STATUS_FAILED else "JobExecutionError: boom"
            return JobResult(job_name, "run_%s" % job_name, status, None, None, dict(metrics or {}), error)

    FakeJob.job_name = job_name
    return FakeJob


def loader_for(calls, statuses=None):
    statuses = statuses or {}

    def load(group, step):
        return make_job_class(sr.job_name_for(group, step), statuses.get(step), calls)
    return load


# ---------------------------------------------------------------------------------------
# registry contract
# ---------------------------------------------------------------------------------------
def test_registry_matches_documented_targets():
    actual = dict(((s.group, s.step), "%s:%s" % (s.module[len("store_analytics."):], s.class_name))
                  for s in ALL_SPECS)
    assert actual == EXPECTED_TARGETS


def test_step_order_matches_registry_groups():
    assert list(sr.STEP_ORDER) == ["ingestion", "staging", "core", "features", "scoring", "marts", "dq",
                                   "reports", "maintenance"]
    for group, steps in sr.STEP_ORDER.items():
        assert list(steps) == list(sr.STEP_REGISTRY[group])
    assert sr.steps_for("core").index("dim_customer") < sr.steps_for("core").index("fact_sales")


def test_job_names_follow_conventions_and_are_unique():
    names = [s.job_name for s in ALL_SPECS]
    assert len(names) == len(set(names))
    assert sr.job_name_for("ingestion", "fx_rates") == "extract_fx_rates"
    assert sr.job_name_for("ingestion", "register_partitions") == "register_raw_partitions"
    assert sr.job_name_for("staging", "loyalty_events") == "stage_loyalty_events"
    assert sr.job_name_for("core", "web_sessions") == "build_web_sessions"
    assert sr.job_name_for("scoring", "champion_challenger") == "eval_champion_challenger"
    assert sr.job_name_for("scoring", "publish_scores") == "publish_scores"
    assert sr.job_name_for("marts", "attribution") == "analysis_attribution"
    assert sr.job_name_for("marts", "store_clustering") == "train_store_clustering"
    assert sr.job_name_for("dq", "dq_checks") == "dq_checks"
    assert sr.job_name_for("dq", "model_drift") == "dq_model_drift"
    assert sr.job_name_for("maintenance", "compaction") == "maint_compaction"


def test_every_job_name_has_a_spark_profile(job_config):
    overrides = job_config.get("spark_profiles.job_overrides") or {}
    missing = [s.job_name for s in ALL_SPECS if s.job_name not in overrides]
    assert missing == []


@pytest.mark.parametrize("spec", ALL_SPECS, ids=["%s.%s" % (s.group, s.step) for s in ALL_SPECS])
def test_registered_class_imports_and_declares_lineage(spec):
    from store_analytics.common.job_base import SparkJob
    try:
        module = importlib.import_module(spec.module)
    except ImportError as exc:
        missing = getattr(exc, "name", "") or ""
        if spec.module.startswith(missing) or missing == spec.module:
            pytest.skip("module %s not present yet" % spec.module)
        if missing.split(".")[0] in ("paramiko", "sklearn", "openpyxl", "pyarrow"):
            pytest.skip("optional dependency %s missing for %s" % (missing, spec.module))
        raise
    job_cls = getattr(module, spec.class_name, None)
    assert job_cls is not None, "%s does not define %s" % (spec.module, spec.class_name)
    assert issubclass(job_cls, SparkJob)
    assert job_cls.job_name == spec.job_name
    assert isinstance(job_cls.input_tables, tuple) and isinstance(job_cls.output_tables, tuple)
    assert job_cls.pipeline


def test_lookup_helpers():
    spec = sr.parse_step_ref("features.basket_affinity")
    assert (spec.group, spec.step, spec.class_name) == ("features", "basket_affinity", "BasketAffinityJob")
    assert sr.parse_step_ref("core:price_promo_bridge").job_name == "build_price_promo_bridge"
    assert sr.find_step_by_job_name("build_fact_sales").step == "fact_sales"
    assert sr.find_step_by_job_name("no_such_job") is None
    assert sr.is_heavy("core", "price_promo_bridge") and not sr.is_heavy("core", "fact_sales")
    with pytest.raises(KeyError):
        sr.get_step("core", "fact_sales_v1")
    with pytest.raises(KeyError):
        sr.parse_step_ref("fact_sales")
    rows = sr.describe_registry()
    assert len(rows) == len(EXPECTED_TARGETS)


def test_profile_for_steps_takes_the_largest(job_config):
    assert sr.profile_for_steps("core", ["dim_store", "dim_customer"], job_config) == "large"
    assert sr.profile_for_steps("core", ["dim_store", "dim_date"], job_config) == "small"
    assert sr.profile_for_steps("reports", ["daily_sales", "promo"], job_config) == "reporting"
    assert sr.profile_for_steps("reports", ["daily_sales", "tableau_refresh"], job_config) == "small"
    assert sr.profile_for_steps("core", ["dim_store"], job_config, requested="heavy") == "heavy"


# ---------------------------------------------------------------------------------------
# StepRunner
# ---------------------------------------------------------------------------------------
def test_step_runner_passes_params_and_collects_outcomes(job_config, run_date):
    calls = []
    runner = sr.StepRunner(None, job_config, run_date, params={"step": "x", "late_window_days": "7"},
                           class_loader=loader_for(calls))
    outcomes = runner.run_steps("core", ["dim_store", "fact_sales"], step_params=lambda s: {"phase": s})
    assert [o.status for o in outcomes] == [STATUS_SUCCESS, STATUS_SUCCESS]
    assert calls[0][0] == "build_dim_store"
    assert calls[1][2] == {"late_window_days": "7", "phase": "fact_sales"}
    assert "step" not in calls[0][2]
    assert outcomes[1].run_id == "run_build_fact_sales"


def test_step_runner_fail_fast_and_blockers(job_config, run_date):
    calls = []
    loader = loader_for(calls, {"dim_store": [STATUS_FAILED]})
    runner = sr.StepRunner(None, job_config, run_date, class_loader=loader, fail_fast=True)
    outcomes = runner.run_steps("core", ["dim_store", "dim_product"])
    assert [o.step for o in outcomes] == ["dim_store"]

    runner = sr.StepRunner(None, job_config, run_date, class_loader=loader, fail_fast=False)
    blockers = lambda step, done: "dim failed" if step == "fact_sales" and done[0].status == STATUS_FAILED else None
    outcomes = runner.run_steps("core", ["dim_store", "dim_product", "fact_sales"], blockers=blockers,
                                gate=lambda step: "not due" if step == "dim_product" else None)
    assert [o.status for o in outcomes] == [STATUS_FAILED, STATUS_SKIPPED, STATUS_SKIPPED]
    assert outcomes[2].metrics["skip_reason"] == "dim failed"
    assert sr.exit_code_for(outcomes) == 1
    summary = sr.summarize_outcomes(outcomes)
    assert summary["counts"][STATUS_SKIPPED] == 2 and summary["failed"] == ["core.dim_store"]


def test_step_runner_retries_with_backoff(job_config, run_date):
    sleeps = []
    job_cls = make_job_class("score_churn", [STATUS_FAILED, STATUS_FAILED, STATUS_SUCCESS])
    runner = sr.StepRunner(None, job_config, run_date, class_loader=lambda g, s: job_cls, sleep=sleeps.append)
    outcome = runner.run_step("scoring", "churn", max_attempts=3, retry_delay_seconds=10)
    assert outcome.status == STATUS_SUCCESS and outcome.attempts == 3
    assert sleeps == [10, 20]


def test_step_runner_load_failure_is_an_outcome(job_config, run_date):
    def broken(group, step):
        raise ImportError("No module named 'store_analytics.reporting.promo_report'")
    outcome = sr.StepRunner(None, job_config, run_date, class_loader=broken).run_step("reports", "promo")
    assert outcome.status == STATUS_FAILED and "cannot load reports.promo" in outcome.error


def test_group_runner_main_opens_one_session(monkeypatch, job_config):
    from store_analytics.jobs.run_staging import StagingRunner
    sessions, stopped, calls = [], [], []
    monkeypatch.setattr(sr, "get_spark_session", lambda name, config, profile=None, extra_conf=None:
                        sessions.append((name, profile)) or object())
    monkeypatch.setattr(sr, "stop_spark_session", lambda spark: stopped.append(spark))
    code = StagingRunner.main(["--env", "dev", "--run-date", "2024-01-15", "--step", "product,pos_line_items"],
                              class_loader=loader_for(calls))
    assert code == 0
    assert sessions == [("run_staging", "large")]
    assert [c[0] for c in calls] == ["stage_pos_line_items", "stage_product"]
    assert len(stopped) == 1


def test_group_runner_rejects_unknown_step(monkeypatch):
    from store_analytics.jobs.run_staging import StagingRunner
    monkeypatch.setattr(sr, "get_spark_session", lambda *a, **k: pytest.fail("no session expected"))
    assert StagingRunner.main(["--run-date", "2024-01-15", "--step", "pos_headers"], class_loader=loader_for([])) == 2
