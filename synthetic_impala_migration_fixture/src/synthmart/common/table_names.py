"""Fully-qualified Hive/Impala object names used across synthmart.

Keep in sync with sql/ddl/, sql/views/ and synthetic_table_catalog.csv.
"""

# --- SYNTH_RAW
RAW_ACCOUNTS = "synth_raw.accounts_raw"
RAW_CUSTOMERS = "synth_raw.customers_raw"
RAW_TRANSACTIONS = "synth_raw.transactions_raw"
RAW_PRODUCTS = "synth_raw.products_raw"
RAW_APPLICATIONS = "synth_raw.applications_raw"
RAW_INTERACTIONS = "synth_raw.interactions_raw"
RAW_MERCHANTS = "synth_raw.merchants_raw"
RAW_BRANCHES = "synth_raw.branches_raw"
RAW_FX_RATES = "synth_raw.fx_rates_raw"
RAW_BUREAU_SCORES = "synth_raw.bureau_scores_raw"

# --- SYNTH_STAGE
STG_ACCOUNTS = "synth_stage.accounts_stg"
STG_CUSTOMERS = "synth_stage.customers_stg"
STG_TRANSACTIONS = "synth_stage.transactions_stg"
STG_PRODUCTS = "synth_stage.products_stg"
STG_APPLICATIONS = "synth_stage.applications_stg"
STG_INTERACTIONS = "synth_stage.interactions_stg"
STG_MERCHANTS = "synth_stage.merchants_stg"
STG_FX_RATES = "synth_stage.fx_rates_stg"
STG_BUREAU_SCORES = "synth_stage.bureau_scores_stg"
STG_REJECTED_RECORDS = "synth_stage.rejected_records"

# --- SYNTH_CORE
CORE_DIM_CUSTOMER = "synth_core.dim_customer"
CORE_DIM_ACCOUNT = "synth_core.dim_account"
CORE_DIM_PRODUCT = "synth_core.dim_product"
CORE_DIM_MERCHANT = "synth_core.dim_merchant"
CORE_DIM_BRANCH = "synth_core.dim_branch"
CORE_DIM_DATE = "synth_core.dim_date"
CORE_FACT_TRANSACTION = "synth_core.fact_transaction"
CORE_FACT_APPLICATION = "synth_core.fact_application"
CORE_FACT_INTERACTION = "synth_core.fact_interaction"
CORE_SNAP_ACCOUNT_DAILY = "synth_core.snap_account_daily"
CORE_SNAP_CUSTOMER_MONTHLY = "synth_core.snap_customer_monthly"
CORE_BRIDGE_CUSTOMER_ACCOUNT = "synth_core.bridge_customer_account"
CORE_VW_ACTIVE_ACCOUNTS = "synth_core.vw_active_accounts"
CORE_VW_CUSTOMER_CURRENT = "synth_core.vw_customer_current"

# --- SYNTH_FEATURES
FEAT_TXN_VELOCITY = "synth_features.feat_txn_velocity"
FEAT_BALANCE_TREND = "synth_features.feat_balance_trend"
FEAT_INTERACTION_SIGNALS = "synth_features.feat_interaction_signals"
FEAT_APPLICATION_PROFILE = "synth_features.feat_application_profile"
FEAT_CUSTOMER_RISK = "synth_features.feat_customer_risk"
FEAT_STORE_WIDE = "synth_features.feat_store_wide"
FEAT_MODEL_SCORES = "synth_features.model_scores"
FEAT_VW_LATEST_FEATURES = "synth_features.vw_latest_features"

# --- SYNTH_MART
MART_AGG_DAILY_TXN_SUMMARY = "synth_mart.agg_daily_txn_summary"
MART_AGG_MONTHLY_PRODUCT_PERF = "synth_mart.agg_monthly_product_perf"
MART_CUSTOMER_360 = "synth_mart.customer_360"
MART_RISK_PORTFOLIO_SUMMARY = "synth_mart.risk_portfolio_summary"
MART_APPLICATION_FUNNEL = "synth_mart.application_funnel"
MART_MERCHANT_RANKINGS = "synth_mart.merchant_rankings"
MART_COLLECTIONS_WATCHLIST = "synth_mart.collections_watchlist"
MART_VW_EXECUTIVE_KPIS = "synth_mart.vw_executive_kpis"
MART_VW_WATCHLIST_HIGH_PRIORITY = "synth_mart.vw_watchlist_high_priority"

# --- SYNTH_AUDIT
AUDIT_JOB_RUN_LOG = "synth_audit.job_run_log"
AUDIT_ROW_COUNT_RECONCILIATION = "synth_audit.row_count_reconciliation"
AUDIT_DATA_QUALITY_RESULTS = "synth_audit.data_quality_results"
AUDIT_BATCH_CONTROL = "synth_audit.batch_control"
AUDIT_SCHEMA_DRIFT_EVENTS = "synth_audit.schema_drift_events"
AUDIT_MODEL_MONITORING_METRICS = "synth_audit.model_monitoring_metrics"
AUDIT_VW_LATEST_JOB_STATUS = "synth_audit.vw_latest_job_status"

SCHEMAS = ("synth_raw", "synth_stage", "synth_core", "synth_features", "synth_mart", "synth_audit")

# object type per table: EXTERNAL, MANAGED or VIEW
TABLE_TYPES = {
    RAW_ACCOUNTS: "EXTERNAL",
    RAW_CUSTOMERS: "EXTERNAL",
    RAW_TRANSACTIONS: "EXTERNAL",
    RAW_PRODUCTS: "EXTERNAL",
    RAW_APPLICATIONS: "EXTERNAL",
    RAW_INTERACTIONS: "EXTERNAL",
    RAW_MERCHANTS: "EXTERNAL",
    RAW_BRANCHES: "EXTERNAL",
    RAW_FX_RATES: "EXTERNAL",
    RAW_BUREAU_SCORES: "EXTERNAL",
    STG_ACCOUNTS: "EXTERNAL",
    STG_CUSTOMERS: "EXTERNAL",
    STG_TRANSACTIONS: "EXTERNAL",
    STG_PRODUCTS: "MANAGED",
    STG_APPLICATIONS: "EXTERNAL",
    STG_INTERACTIONS: "EXTERNAL",
    STG_MERCHANTS: "EXTERNAL",
    STG_FX_RATES: "EXTERNAL",
    STG_BUREAU_SCORES: "EXTERNAL",
    STG_REJECTED_RECORDS: "EXTERNAL",
    CORE_DIM_CUSTOMER: "MANAGED",
    CORE_DIM_ACCOUNT: "MANAGED",
    CORE_DIM_PRODUCT: "MANAGED",
    CORE_DIM_MERCHANT: "MANAGED",
    CORE_DIM_BRANCH: "MANAGED",
    CORE_DIM_DATE: "MANAGED",
    CORE_FACT_TRANSACTION: "MANAGED",
    CORE_FACT_APPLICATION: "MANAGED",
    CORE_FACT_INTERACTION: "MANAGED",
    CORE_SNAP_ACCOUNT_DAILY: "MANAGED",
    CORE_SNAP_CUSTOMER_MONTHLY: "MANAGED",
    CORE_BRIDGE_CUSTOMER_ACCOUNT: "MANAGED",
    CORE_VW_ACTIVE_ACCOUNTS: "VIEW",
    CORE_VW_CUSTOMER_CURRENT: "VIEW",
    FEAT_TXN_VELOCITY: "EXTERNAL",
    FEAT_BALANCE_TREND: "EXTERNAL",
    FEAT_INTERACTION_SIGNALS: "EXTERNAL",
    FEAT_APPLICATION_PROFILE: "EXTERNAL",
    FEAT_CUSTOMER_RISK: "EXTERNAL",
    FEAT_STORE_WIDE: "EXTERNAL",
    FEAT_MODEL_SCORES: "EXTERNAL",
    FEAT_VW_LATEST_FEATURES: "VIEW",
    MART_AGG_DAILY_TXN_SUMMARY: "EXTERNAL",
    MART_AGG_MONTHLY_PRODUCT_PERF: "EXTERNAL",
    MART_CUSTOMER_360: "EXTERNAL",
    MART_RISK_PORTFOLIO_SUMMARY: "EXTERNAL",
    MART_APPLICATION_FUNNEL: "EXTERNAL",
    MART_MERCHANT_RANKINGS: "EXTERNAL",
    MART_COLLECTIONS_WATCHLIST: "EXTERNAL",
    MART_VW_EXECUTIVE_KPIS: "VIEW",
    MART_VW_WATCHLIST_HIGH_PRIORITY: "VIEW",
    AUDIT_JOB_RUN_LOG: "MANAGED",
    AUDIT_ROW_COUNT_RECONCILIATION: "MANAGED",
    AUDIT_DATA_QUALITY_RESULTS: "MANAGED",
    AUDIT_BATCH_CONTROL: "MANAGED",
    AUDIT_SCHEMA_DRIFT_EVENTS: "MANAGED",
    AUDIT_MODEL_MONITORING_METRICS: "MANAGED",
    AUDIT_VW_LATEST_JOB_STATUS: "VIEW",
}

ALL_TABLES = tuple(TABLE_TYPES)


def split_table(name):
    """Return (schema, table) for a fully-qualified name."""
    if "." not in name:
        raise ValueError("expected schema.table, got %r" % name)
    schema, table = name.split(".", 1)
    return schema, table


def is_view(name):
    return TABLE_TYPES.get(name) == "VIEW"


def tables_in_schema(schema):
    return [t for t in ALL_TABLES if t.startswith(schema + ".")]
