"""
Step registry: ``(group, step)`` -> job class, plus the machinery every runner shares.

The registry is the single place where the Oozie-facing step names (``--step fact_sales``)
are bound to job classes (``engineering.core.fact_sales_builder:FactSalesBuildJob``).
``STEP_ORDER`` is the canonical (dependency) order inside a group: ``--step all`` and
explicit lists are both executed in this order, so ``--step fact_sales,dim_store``
still builds the dimension first.

Targets are strings and imported lazily: a runner only imports the modules of the steps
it executes, so a broken optional dependency of one job (pandas on a gateway, the MLlib
jar) does not take down unrelated steps.

:class:`GroupRunner` is the template the ``run_*.py`` modules subclass.  It parses the
standard flags (common.cli), loads the configuration, opens one SparkSession sized for
the most demanding selected step, runs the steps through :class:`StepRunner` and maps
the outcomes to an exit code for Oozie (0 = success/partial/skipped, 1 = a step failed,
2 = configuration or usage error).
"""
import collections
import importlib
import logging
import sys
import time

from store_analytics.common.cli import build_job_arg_parser, expand_steps, params_from_args, resolve_run_date, \
    validate_date_window
from store_analytics.common.config_loader import load_config
from store_analytics.common.constants import (
    EXIT_CONFIG_ERROR,
    EXIT_FAILURE,
    EXIT_SUCCESS,
    STATUS_FAILED,
    STATUS_PARTIAL,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
)
from store_analytics.common.exceptions import ConfigError, describe_exception
from store_analytics.common.logging_utils import configure_logging, format_duration, log_banner
from store_analytics.common.spark_session import get_spark_session, resolve_profile_name, stop_spark_session

LOGGER = logging.getLogger(__name__)

PACKAGE = "store_analytics"

_ING = "ingestion."
_STG = "engineering.staging."
_CORE = "engineering.core."
_FEAT = "features."
_SCORE = "scoring."
_ANA = "analytics."
_MON = "monitoring."
_REP = "reporting."

STEP_REGISTRY = collections.OrderedDict([
    ("ingestion", collections.OrderedDict([
        ("pos_transactions", _ING + "pos_ingest:PosTransactionsIngestJob"),
        ("pos_line_items", _ING + "pos_ingest:PosLineItemsIngestJob"),
        ("ecom_orders", _ING + "ecom_orders_ingest:EcomOrdersIngestJob"),
        ("clickstream", _ING + "clickstream_ingest:ClickstreamIngestJob"),
        ("customer_master", _ING + "customer_cdc_ingest:CustomerCdcIngestJob"),
        ("loyalty_events", _ING + "loyalty_events_ingest:LoyaltyEventsIngestJob"),
        ("product_catalog", _ING + "product_catalog_ingest:ProductCatalogIngestJob"),
        ("price_history", _ING + "merch_supply_ingest:PriceHistoryIngestJob"),
        ("shipments", _ING + "merch_supply_ingest:ShipmentsIngestJob"),
        ("returns", _ING + "merch_supply_ingest:ReturnsIngestJob"),
        ("inventory_snapshot", _ING + "inventory_snapshot_ingest:InventorySnapshotIngestJob"),
        ("promotions", _ING + "promotions_ingest:PromotionsIngestJob"),
        ("store_master", _ING + "jdbc_extracts:StoreMasterJdbcExtractJob"),
        ("fx_rates", _ING + "jdbc_extracts:FxRatesJdbcExtractJob"),
        ("crm_customer_full", _ING + "jdbc_extracts:CrmCustomerFullExtractJob"),
        ("register_partitions", _ING + "raw_partition_register:RegisterRawPartitionsJob"),
    ])),
    ("staging", collections.OrderedDict([
        ("pos_transactions", _STG + "stage_pos_transactions:StagePosTransactionsJob"),
        ("pos_line_items", _STG + "stage_pos_line_items:StagePosLineItemsJob"),
        ("ecom_orders", _STG + "stage_ecom_orders:StageEcomOrdersJob"),
        ("clickstream", _STG + "stage_clickstream:StageClickstreamJob"),
        ("customer_cdc", _STG + "stage_customer_cdc:StageCustomerCdcJob"),
        ("loyalty_events", _STG + "stage_loyalty:StageLoyaltyEventsJob"),
        ("product", _STG + "stage_product:StageProductJob"),
        ("price_history", _STG + "stage_sql_driven:StagePriceHistoryJob"),
        ("inventory_snapshot", _STG + "stage_sql_driven:StageInventorySnapshotJob"),
        ("shipments", _STG + "stage_sql_driven:StageShipmentsJob"),
        ("promotions", _STG + "stage_promotions:StagePromotionsJob"),
        ("returns", _STG + "stage_returns:StageReturnsJob"),
    ])),
    ("core", collections.OrderedDict([
        ("dim_date", _CORE + "dim_date_builder:DimDateBuildJob"),
        ("dim_store", _CORE + "dim_store_builder:DimStoreBuildJob"),
        ("dim_product", _CORE + "dim_product_scd2:DimProductScd2Job"),
        ("dim_customer", _CORE + "dim_customer_scd2:DimCustomerScd2Job"),
        ("dim_supplier", _CORE + "dim_supplier_builder:DimSupplierBuildJob"),
        ("dim_promotion", _CORE + "dim_promotion_builder:DimPromotionBuildJob"),
        ("fact_sales", _CORE + "fact_sales_builder:FactSalesBuildJob"),
        ("fact_returns", _CORE + "fact_returns_builder:FactReturnsBuildJob"),
        ("fact_inventory", _CORE + "fact_inventory_builder:FactInventoryBuildJob"),
        ("fact_loyalty_ledger", _CORE + "fact_loyalty_ledger_builder:FactLoyaltyLedgerBuildJob"),
        ("web_sessions", _CORE + "web_sessionization:WebSessionizationJob"),
        ("price_promo_bridge", _CORE + "price_promo_bridge:PricePromoBridgeJob"),
    ])),
    ("features", collections.OrderedDict([
        ("customer_rfm", _FEAT + "customer_rfm:CustomerRfmJob"),
        ("customer_behavior", _FEAT + "customer_behavior:CustomerBehaviorFeaturesJob"),
        ("customer_ltv_history", _FEAT + "customer_ltv_history:CustomerLtvHistoryJob"),
        ("product_demand", _FEAT + "product_demand_features:ProductDemandFeaturesJob"),
        ("store_performance", _FEAT + "store_performance_features:StorePerformanceFeaturesJob"),
        ("basket_affinity", _FEAT + "basket_affinity:BasketAffinityJob"),
        ("price_elasticity", _FEAT + "price_elasticity:PriceElasticityJob"),
    ])),
    ("scoring", collections.OrderedDict([
        ("churn", _SCORE + "churn_scoring:ChurnScoringJob"),
        ("propensity", _SCORE + "propensity_scoring:PropensityScoringJob"),
        ("propensity_legacy", _SCORE + "legacy_mllib_scoring:LegacyMllibPropensityJob"),
        ("demand_forecast", _SCORE + "demand_forecast_scoring:DemandForecastScoringJob"),
        ("champion_challenger", _SCORE + "champion_challenger:ChampionChallengerJob"),
        ("publish_scores", _SCORE + "score_publisher:ScorePublishJob"),
    ])),
    ("marts", collections.OrderedDict([
        ("customer_360", _ANA + "customer_360_builder:Customer360BuildJob"),
        ("inventory_health", _ANA + "inventory_health:InventoryHealthJob"),
        ("promo_effectiveness", _ANA + "promo_effectiveness:PromoEffectivenessJob"),
        ("market_basket", _ANA + "market_basket_mart:MarketBasketMartJob"),
        ("exec_kpi", _ANA + "exec_kpi_builder:ExecKpiBuildJob"),
        ("margin_analysis", _ANA + "margin_analysis:MarginAnalysisJob"),
        ("cohort_analysis", _ANA + "cohort_analysis:CohortAnalysisJob"),
        ("return_rate_analysis", _ANA + "return_rate_analysis:ReturnRateAnalysisJob"),
        ("attribution", _ANA + "attribution_model:AttributionModelJob"),
        ("store_clustering", _ANA + "store_clustering:StoreClusteringJob"),
        ("replenishment", _ANA + "replenishment_analysis:ReplenishmentAnalysisJob"),
    ])),
    ("dq", collections.OrderedDict([
        ("dq_checks", _MON + "dq_runner:DataQualityJob"),
        ("reconciliation", _MON + "row_count_reconciler:RowCountReconciliationJob"),
        ("sla", _MON + "sla_monitor:SlaMonitorJob"),
        ("schema_drift", _MON + "schema_drift_detector:SchemaDriftJob"),
        ("partition_health", _MON + "partition_health_checker:PartitionHealthJob"),
        ("freshness", _MON + "partition_health_checker:DataFreshnessJob"),
        ("model_drift", _MON + "model_drift_monitor:ModelDriftMonitorJob"),
        ("job_metrics", _MON + "job_metrics_collector:JobMetricsJob"),
        ("audit_report", _MON + "audit_report:AuditReportJob"),
    ])),
    ("reports", collections.OrderedDict([
        ("daily_sales", _REP + "daily_sales_report:DailySalesReportJob"),
        ("weekly_category", _REP + "weekly_category_report:WeeklyCategoryReportJob"),
        ("exec_dashboard", _REP + "exec_dashboard_export:ExecDashboardExportJob"),
        ("tableau_refresh", _REP + "exec_dashboard_export:TableauExtractRefreshJob"),
        ("finance_margin", _REP + "finance_margin_report:FinanceMarginReportJob"),
        ("inventory_exceptions", _REP + "inventory_exception_report:InventoryExceptionReportJob"),
        ("promo", _REP + "promo_report:PromoReportJob"),
        ("customer_insights", _REP + "customer_insights_report:CustomerInsightsReportJob"),
        ("jdbc_publish", _REP + "jdbc_report_publisher:JdbcReportPublisherJob"),
    ])),
    ("maintenance", collections.OrderedDict([
        ("compaction", "engineering.compaction_job:CompactionJob"),
    ])),
])

STEP_ORDER = collections.OrderedDict((group, tuple(steps)) for group, steps in STEP_REGISTRY.items())

# job_name prefix per group; the exceptions below are the names the audit log has always used
_JOB_PREFIX = {
    "ingestion": "ingest_",
    "staging": "stage_",
    "core": "build_",
    "features": "feat_",
    "scoring": "score_",
    "marts": "mart_",
    "dq": "dq_",
    "reports": "report_",
    "maintenance": "maint_",
}
_JOB_NAME_EXCEPTIONS = {
    ("ingestion", "store_master"): "extract_store_master",
    ("ingestion", "fx_rates"): "extract_fx_rates",
    ("ingestion", "crm_customer_full"): "extract_crm_customer_full",
    ("ingestion", "register_partitions"): "register_raw_partitions",
    ("scoring", "champion_challenger"): "eval_champion_challenger",
    ("scoring", "publish_scores"): "publish_scores",
    ("marts", "margin_analysis"): "analysis_margin_analysis",
    ("marts", "cohort_analysis"): "analysis_cohort_analysis",
    ("marts", "return_rate_analysis"): "analysis_return_rate_analysis",
    ("marts", "attribution"): "analysis_attribution",
    ("marts", "replenishment"): "analysis_replenishment",
    ("marts", "store_clustering"): "train_store_clustering",
    ("dq", "dq_checks"): "dq_checks",
}

# steps excluded from "--step all" unless the runner is asked for them (multi-hour at prod volume)
HEAVY_STEPS = frozenset([
    ("core", "price_promo_bridge"),
])

# Spark profiles ordered by size; a runner executing several steps in one session takes the largest
PROFILE_RANK = {"small": 1, "reporting": 1, "medium": 2, "large": 3, "heavy": 4}

StepSpec = collections.namedtuple("StepSpec", "group step module class_name job_name")
StepOutcome = collections.namedtuple(
    "StepOutcome", "group step job_name status run_id duration_sec error metrics attempts")


# ---------------------------------------------------------------------------------------
# lookups
# ---------------------------------------------------------------------------------------
def groups():
    return list(STEP_REGISTRY)


def steps_for(group):
    if group not in STEP_REGISTRY:
        raise KeyError("unknown step group %r (known: %s)" % (group, ", ".join(STEP_REGISTRY)))
    return list(STEP_ORDER[group])


def job_name_for(group, step):
    """job_name the class of ``(group, step)`` declares (audit log / job_profiles key)."""
    get_target(group, step)
    return _JOB_NAME_EXCEPTIONS.get((group, step), _JOB_PREFIX[group] + step)


def get_target(group, step):
    try:
        return STEP_REGISTRY[group][step]
    except KeyError:
        if group not in STEP_REGISTRY:
            raise KeyError("unknown step group %r (known: %s)" % (group, ", ".join(STEP_REGISTRY)))
        raise KeyError("unknown step %r in group %s (known: %s)" % (step, group, ", ".join(STEP_ORDER[group])))


def get_step(group, step):
    target = get_target(group, step)
    module, class_name = target.split(":", 1)
    return StepSpec(group, step, "%s.%s" % (PACKAGE, module), class_name, job_name_for(group, step))


def iter_steps(group=None):
    for group_name in ([group] if group else groups()):
        for step in steps_for(group_name):
            yield get_step(group_name, step)


def parse_step_ref(ref):
    """``"features.basket_affinity"`` (or ``features:basket_affinity``) -> StepSpec."""
    text = str(ref or "").strip()
    for separator in (".", ":"):
        if separator in text:
            group, step = text.split(separator, 1)
            return get_step(group.strip(), step.strip())
    raise KeyError("step reference %r must look like <group>.<step>" % (ref,))


def find_step_by_job_name(job_name):
    """StepSpec whose job_name is ``job_name`` (None when no step declares it)."""
    for spec in iter_steps():
        if spec.job_name == job_name:
            return spec
    return None


def is_heavy(group, step):
    return (group, step) in HEAVY_STEPS


def load_step_class(group, step):
    """Import and return the job class of ``(group, step)``."""
    spec = get_step(group, step)
    module = importlib.import_module(spec.module)
    try:
        return getattr(module, spec.class_name)
    except AttributeError:
        raise ImportError("%s does not define %s (registry entry %s.%s)"
                          % (spec.module, spec.class_name, group, step))


def describe_registry():
    """``[{group, step, class, job_name, heavy}]`` for docs and ``--list`` output."""
    return [collections.OrderedDict([
        ("group", spec.group), ("step", spec.step), ("class", "%s:%s" % (spec.module, spec.class_name)),
        ("job_name", spec.job_name), ("heavy", is_heavy(spec.group, spec.step)),
    ]) for spec in iter_steps()]


def profile_for_steps(group, steps, config, requested=None):
    """Profile of the largest step (``--spark-profile`` wins); ``reporting`` only if all agree."""
    if requested:
        return resolve_profile_name(None, config, requested=requested)
    profiles = [resolve_profile_name(job_name_for(group, step), config) for step in steps]
    if not profiles:
        return resolve_profile_name(None, config)
    if all(profile == profiles[0] for profile in profiles):
        return profiles[0]
    return max(profiles, key=lambda name: (PROFILE_RANK.get(name, 2), name != "reporting"))


# ---------------------------------------------------------------------------------------
# execution
# ---------------------------------------------------------------------------------------
def skipped_outcome(group, step, reason):
    return StepOutcome(group, step, job_name_for(group, step), STATUS_SKIPPED, None, 0.0, None,
                       {"skip_reason": reason}, 0)


class StepRunner(object):
    """Run registered steps on one SparkSession and collect their outcomes."""

    def __init__(self, spark, config, run_date, dry_run=False, params=None, fail_fast=True,
                 class_loader=None, sleep=None):
        self.spark = spark
        self.config = config
        self.run_date = run_date
        self.dry_run = dry_run
        self.params = dict(params or {})
        self.fail_fast = fail_fast
        self._class_loader = class_loader
        self._sleep = sleep or time.sleep
        self.outcomes = []

    def load(self, group, step):
        loader = self._class_loader or load_step_class
        return loader(group, step)

    def _set_job_group(self, job_name, step):
        try:
            self.spark.sparkContext.setJobGroup(job_name, "%s %s" % (job_name, self.run_date), False)
        except Exception:  # pylint: disable=broad-except
            LOGGER.debug("setJobGroup not available for %s", step)

    def run_step(self, group, step, params=None, max_attempts=1, retry_delay_seconds=0, retry_on=None):
        """Instantiate and run one step; failures become FAILED outcomes, never exceptions."""
        try:
            job_name = job_name_for(group, step)
        except KeyError:
            job_name = None  # ad-hoc job handed in through class_loader (run_marts --sql)
        merged = dict(self.params)
        merged.update(params or {})
        merged.pop("step", None)
        attempts, started = 0, time.time()
        result, error = None, None
        while attempts < max(1, int(max_attempts)):
            attempts += 1
            try:
                job_cls = self.load(group, step)
            except Exception as exc:  # pylint: disable=broad-except
                error = "cannot load %s.%s: %s" % (group, step, describe_exception(exc))
                LOGGER.error(error)
                break
            if job_name is None:
                job_name = getattr(job_cls, "job_name", None) or step
            elif getattr(job_cls, "job_name", None) and job_cls.job_name != job_name:
                LOGGER.warning("%s declares job_name %s, registry expects %s", job_cls.__name__,
                               job_cls.job_name, job_name)
            try:
                self._set_job_group(job_name, step)
                job = job_cls(self.spark, self.config, self.run_date, dry_run=self.dry_run, params=merged)
                result = job.run()
                error = result.error
            except Exception as exc:  # pylint: disable=broad-except
                result, error = None, describe_exception(exc)
                LOGGER.exception("Step %s.%s raised outside the job template", group, step)
            status = result.status if result is not None else STATUS_FAILED
            if status != STATUS_FAILED:
                break
            retryable = retry_on(error) if retry_on is not None else True
            if attempts < max_attempts and retryable:
                delay = retry_delay_seconds * (2 ** (attempts - 1))
                LOGGER.warning("Step %s.%s failed (attempt %d/%d), retrying in %ss: %s", group, step, attempts,
                               max_attempts, delay, error)
                if delay:
                    self._sleep(delay)
            elif not retryable:
                LOGGER.error("Step %s.%s failed with a non-retryable error: %s", group, step, error)
                break
        status = result.status if result is not None else STATUS_FAILED
        outcome = StepOutcome(group, step, job_name, status, result.run_id if result is not None else None,
                              round(time.time() - started, 3), error,
                              dict(result.metrics) if result is not None and result.metrics else {}, attempts)
        self.outcomes.append(outcome)
        return outcome

    def run_steps(self, group, steps, step_params=None, gate=None, blockers=None):
        """Run ``steps`` in order.

        ``step_params(step) -> dict`` adds per-step parameters, ``gate(step) -> reason|None``
        skips a step, ``blockers(step, outcomes) -> reason|None`` skips a step whose
        prerequisites failed.  With ``fail_fast`` the first failure ends the run.
        """
        results = []
        for step in steps:
            reason = gate(step) if gate is not None else None
            if reason is None and blockers is not None:
                reason = blockers(step, results)
            if reason is not None:
                LOGGER.info("Skipping %s.%s: %s", group, step, reason)
                outcome = skipped_outcome(group, step, reason)
                self.outcomes.append(outcome)
                results.append(outcome)
                continue
            outcome = self.run_step(group, step, params=step_params(step) if step_params else None)
            results.append(outcome)
            if outcome.status == STATUS_FAILED and self.fail_fast:
                LOGGER.error("Step %s.%s failed; --fail-fast stops the remaining %d step(s)", group, step,
                             len(steps) - len(results))
                break
        return results


def unusable_steps(outcomes):
    """Steps whose output must not be consumed: failed, or skipped because an upstream failed."""
    unusable = set()
    for outcome in outcomes:
        reason = str((outcome.metrics or {}).get("skip_reason", ""))
        if outcome.status == STATUS_FAILED or (outcome.status == STATUS_SKIPPED and reason.startswith("dependency")):
            unusable.add(outcome.step)
    return unusable


def summarize_outcomes(outcomes):
    counts = collections.OrderedDict((status, 0) for status in
                                     (STATUS_SUCCESS, STATUS_PARTIAL, STATUS_SKIPPED, STATUS_FAILED))
    for outcome in outcomes:
        counts[outcome.status] = counts.get(outcome.status, 0) + 1
    return collections.OrderedDict([
        ("steps", len(outcomes)),
        ("counts", counts),
        ("failed", ["%s.%s" % (o.group, o.step) for o in outcomes if o.status == STATUS_FAILED]),
        ("duration_sec", round(sum(o.duration_sec or 0.0 for o in outcomes), 3)),
    ])


def exit_code_for(outcomes):
    return EXIT_FAILURE if any(o.status == STATUS_FAILED for o in outcomes) else EXIT_SUCCESS


def log_outcomes(logger, title, outcomes):
    logger.info("%s: %d step(s)", title, len(outcomes))
    for outcome in outcomes:
        logger.info("  %-12s %-28s %-8s %8s attempts=%d%s", outcome.group, outcome.step, outcome.status,
                    format_duration(outcome.duration_sec), outcome.attempts,
                    "  error=%s" % outcome.error if outcome.error else "")


class GroupRunner(object):
    """Template for the ``run_*.py`` entry points (see module docstring)."""

    runner_name = None
    group = None
    description = "Run store_analytics steps"
    include_heavy_by_default = False

    def __init__(self, args, config, run_date, class_loader=None):
        self.args = args
        self.config = config
        self.run_date = run_date
        self.params = dict(getattr(args, "params", None) or {})
        self.dry_run = bool(getattr(args, "dry_run", False))
        self.fail_fast = bool(getattr(args, "fail_fast", True))
        self.class_loader = class_loader
        self.logger = logging.getLogger("store_analytics.jobs.%s" % (self.runner_name or "runner"))
        self.step_runner = None
        self.last_outcomes = []

    # -- hooks ----------------------------------------------------------------------------
    @classmethod
    def configure_parser(cls, parser):
        """Add runner-specific arguments."""
        return parser

    def available_steps(self):
        steps = steps_for(self.group)
        if not self.include_heavy_by_default and not getattr(self.args, "include_heavy", False):
            steps = [step for step in steps if not is_heavy(self.group, step)]
        return steps

    def select_steps(self):
        requested = getattr(self.args, "step", None)
        explicit = [s.strip() for s in str(requested or "").split(",") if s.strip() and not s.strip().startswith("-")]
        steps = expand_steps(requested, steps_for(self.group))
        allowed = set(self.available_steps())
        # heavy steps run when named explicitly or with --include-heavy, never through "all"
        return [step for step in steps if step in allowed or step in explicit]

    def step_params(self, step):
        return {}

    def gate(self, step):
        return None

    def blockers(self, step, outcomes):
        return None

    def needs_spark(self, steps):
        return bool(steps)

    def spark_profile(self, steps):
        return profile_for_steps(self.group, steps, self.config, getattr(self.args, "spark_profile", None))

    def spark_extra_conf(self, steps):
        return None

    def new_step_runner(self, spark):
        return StepRunner(spark, self.config, self.run_date, dry_run=self.dry_run, params=self.params,
                          fail_fast=self.fail_fast, class_loader=self.class_loader)

    def execute(self, spark, steps):
        self.step_runner = self.new_step_runner(spark)
        return self.step_runner.run_steps(self.group, steps, step_params=self.step_params, gate=self.gate,
                                          blockers=self.blockers)

    def exit_code(self, outcomes):
        return exit_code_for(outcomes)

    # -- CLI ------------------------------------------------------------------------------
    @classmethod
    def build_parser(cls):
        parser = build_job_arg_parser(cls.description)
        cls.configure_parser(parser)
        return parser

    @classmethod
    def main(cls, argv=None, class_loader=None):
        parser = cls.build_parser()
        args = parser.parse_args(argv)
        try:
            validate_date_window(args)
            args.params = params_from_args(args)
        except ValueError as exc:
            parser.error(str(exc))
        try:
            config = load_config(args.env, args.config_dir)
        except ConfigError as exc:
            sys.stderr.write("%s: configuration error: %s\n" % (cls.runner_name, exc))
            return EXIT_CONFIG_ERROR
        configure_logging(config, level=args.log_level)
        runner = cls(args, config, resolve_run_date(args), class_loader=class_loader)
        return runner.run()

    def run(self):
        try:
            steps = self.select_steps()
        except (ValueError, KeyError, ConfigError) as exc:
            self.logger.error("%s: %s", self.runner_name, exc)
            return EXIT_CONFIG_ERROR
        log_banner(self.logger, "%s %s" % (self.runner_name, self.run_date), env=self.config.env,
                   steps=",".join(steps) or "-", dry_run=self.dry_run, fail_fast=self.fail_fast)
        if not steps:
            self.logger.warning("Nothing selected for %s; exiting", self.runner_name)
            return EXIT_SUCCESS
        spark = None
        try:
            if self.needs_spark(steps):
                try:
                    profile = self.spark_profile(steps)
                except ConfigError as exc:
                    self.logger.error("%s: %s", self.runner_name, exc)
                    return EXIT_CONFIG_ERROR
                spark = get_spark_session(self.runner_name, self.config, profile=profile,
                                          extra_conf=self.spark_extra_conf(steps))
            outcomes = self.execute(spark, steps)
        except Exception as exc:  # pylint: disable=broad-except
            self.logger.exception("%s aborted: %s", self.runner_name, describe_exception(exc))
            return EXIT_FAILURE
        finally:
            if spark is not None and self.config.get_bool("spark.stop_session_on_exit", True):
                stop_spark_session(spark)
        log_outcomes(self.logger, "%s summary" % self.runner_name, outcomes)
        self.last_outcomes = outcomes
        return self.exit_code(outcomes)
