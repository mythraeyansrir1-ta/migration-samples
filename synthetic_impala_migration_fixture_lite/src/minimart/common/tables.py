"""Table names and column layout for every catalog object (pure Python, no Spark).

Keep in sync with sql/ddl/, sql/views/ and synthetic_table_catalog.csv.
"""

# --- SYNTH_RAW
RAW_ACCT_MASTER = "synth_raw.acct_master_raw"
RAW_CUST_PROFILE = "synth_raw.cust_profile_raw"
RAW_TXN_EVENTS = "synth_raw.txn_events_raw"
RAW_PRODUCT_REF = "synth_raw.product_ref_raw"
RAW_LOAN_APP = "synth_raw.loan_app_raw"
RAW_CONTACT_EVENTS = "synth_raw.contact_events_raw"
RAW_VENDOR_RISK = "synth_raw.vendor_risk_raw"
RAW_MERCHANT_REF = "synth_raw.merchant_ref_raw"

# --- SYNTH_STAGE
STG_ACCT_MASTER = "synth_stage.acct_master_stg"
STG_CUST_PROFILE = "synth_stage.cust_profile_stg"
STG_TXN_EVENTS = "synth_stage.txn_events_stg"
STG_PRODUCT_REF = "synth_stage.product_ref_stg"
STG_LOAN_APP = "synth_stage.loan_app_stg"
STG_CONTACT_EVENTS = "synth_stage.contact_events_stg"
STG_VENDOR_RISK = "synth_stage.vendor_risk_stg"
STG_MERCHANT_REF = "synth_stage.merchant_ref_stg"

# --- SYNTH_CORE
CORE_D_CUSTOMER = "synth_core.d_customer"
CORE_D_ACCOUNT = "synth_core.d_account"
CORE_D_PRODUCT = "synth_core.d_product"
CORE_D_MERCHANT = "synth_core.d_merchant"
CORE_D_CALENDAR = "synth_core.d_calendar"
CORE_F_TXN = "synth_core.f_txn"
CORE_F_LOAN_APP = "synth_core.f_loan_app"
CORE_S_ACCOUNT_DAILY = "synth_core.s_account_daily"
CORE_V_OPEN_ACCOUNTS = "synth_core.v_open_accounts"

# --- SYNTH_FEATURES
FT_TXN_WINDOWS = "synth_features.ft_txn_windows"
FT_ACCOUNT_HEALTH = "synth_features.ft_account_health"
FT_CONTACT_SIGNALS = "synth_features.ft_contact_signals"
FT_CUSTOMER_PROFILE = "synth_features.ft_customer_profile"
FT_SCORE_OUTPUT = "synth_features.score_output"
FT_V_LATEST_PROFILE = "synth_features.v_latest_profile"

# --- SYNTH_MART
MART_DAILY_CHANNEL_KPI = "synth_mart.m_daily_channel_kpi"
MART_MONTHLY_PRODUCT = "synth_mart.m_monthly_product"
MART_CUSTOMER_SUMMARY = "synth_mart.m_customer_summary"
MART_RISK_BANDS = "synth_mart.m_risk_bands"
MART_APP_FUNNEL = "synth_mart.m_app_funnel"
MART_V_KPI_BOARD = "synth_mart.v_kpi_board"

# --- SYNTH_AUDIT
AUDIT_RUN_LOG = "synth_audit.run_log"
AUDIT_DQ_OUTCOME = "synth_audit.dq_outcome"
AUDIT_BATCH_CTRL = "synth_audit.batch_ctrl"


TABLE_TYPES = {
    RAW_ACCT_MASTER: "EXTERNAL",
    RAW_CUST_PROFILE: "EXTERNAL",
    RAW_TXN_EVENTS: "EXTERNAL",
    RAW_PRODUCT_REF: "EXTERNAL",
    RAW_LOAN_APP: "EXTERNAL",
    RAW_CONTACT_EVENTS: "EXTERNAL",
    RAW_VENDOR_RISK: "EXTERNAL",
    RAW_MERCHANT_REF: "EXTERNAL",
    STG_ACCT_MASTER: "EXTERNAL",
    STG_CUST_PROFILE: "EXTERNAL",
    STG_TXN_EVENTS: "EXTERNAL",
    STG_PRODUCT_REF: "MANAGED",
    STG_LOAN_APP: "EXTERNAL",
    STG_CONTACT_EVENTS: "EXTERNAL",
    STG_VENDOR_RISK: "EXTERNAL",
    STG_MERCHANT_REF: "EXTERNAL",
    CORE_D_CUSTOMER: "MANAGED",
    CORE_D_ACCOUNT: "MANAGED",
    CORE_D_PRODUCT: "MANAGED",
    CORE_D_MERCHANT: "MANAGED",
    CORE_D_CALENDAR: "MANAGED",
    CORE_F_TXN: "MANAGED",
    CORE_F_LOAN_APP: "MANAGED",
    CORE_S_ACCOUNT_DAILY: "MANAGED",
    CORE_V_OPEN_ACCOUNTS: "VIEW",
    FT_TXN_WINDOWS: "EXTERNAL",
    FT_ACCOUNT_HEALTH: "EXTERNAL",
    FT_CONTACT_SIGNALS: "EXTERNAL",
    FT_CUSTOMER_PROFILE: "EXTERNAL",
    FT_SCORE_OUTPUT: "EXTERNAL",
    FT_V_LATEST_PROFILE: "VIEW",
    MART_DAILY_CHANNEL_KPI: "EXTERNAL",
    MART_MONTHLY_PRODUCT: "EXTERNAL",
    MART_CUSTOMER_SUMMARY: "MANAGED",
    MART_RISK_BANDS: "EXTERNAL",
    MART_APP_FUNNEL: "EXTERNAL",
    MART_V_KPI_BOARD: "VIEW",
    AUDIT_RUN_LOG: "MANAGED",
    AUDIT_DQ_OUTCOME: "MANAGED",
    AUDIT_BATCH_CTRL: "MANAGED",
}

ALL_TABLES = tuple(TABLE_TYPES)

COLUMNS = {
    RAW_ACCT_MASTER: ["acct_no", "cust_no", "product_cd", "opened_on", "closed_on", "acct_status", "limit_amt", "balance_amt", "ccy"],
    RAW_CUST_PROFILE: ["cust_no", "display_name", "birth_yr", "email", "phones", "addr", "tier", "created_at"],
    RAW_TXN_EVENTS: ["txn_ref", "acct_no", "merchant_cd", "event_ts", "amt", "ccy", "channel", "txn_kind"],
    RAW_PRODUCT_REF: ["product_cd", "product_name", "family", "apr", "fee", "active_flag"],
    RAW_LOAN_APP: ["app_ref", "cust_no", "product_cd", "channel", "req_amt", "submitted_at", "outcome", "decided_at", "attrs"],
    RAW_CONTACT_EVENTS: ["contact_ref", "cust_no", "channel", "reason", "event_ts", "handle_secs", "sentiment", "labels"],
    RAW_VENDOR_RISK: ["cust_no", "vendor_score", "vendor_band", "enquiries_6m", "flags", "as_of"],
    RAW_MERCHANT_REF: ["merchant_cd", "merchant_name", "mcc", "city", "region"],
    STG_ACCT_MASTER: ["acct_no", "cust_no", "product_cd", "opened_on", "closed_on", "acct_status", "limit_amt", "balance_amt", "ccy", "row_hash", "loaded_at"],
    STG_CUST_PROFILE: ["cust_no", "display_name", "birth_yr", "email_masked", "phones", "addr", "tier", "created_at", "row_hash", "loaded_at"],
    STG_TXN_EVENTS: ["txn_ref", "acct_no", "merchant_cd", "event_ts", "amt", "ccy", "channel", "txn_kind", "loaded_at"],
    STG_PRODUCT_REF: ["product_cd", "product_name", "family", "apr", "fee", "active_flag"],
    STG_LOAN_APP: ["app_ref", "cust_no", "product_cd", "channel", "req_amt", "submitted_at", "outcome", "decided_at", "attrs"],
    STG_CONTACT_EVENTS: ["contact_ref", "cust_no", "channel", "reason", "event_ts", "handle_secs", "sentiment", "labels"],
    STG_VENDOR_RISK: ["cust_no", "vendor_score", "vendor_band", "enquiries_6m", "flags", "as_of"],
    STG_MERCHANT_REF: ["merchant_cd", "merchant_name", "mcc", "mcc_group", "city", "region"],
    CORE_D_CUSTOMER: ["cust_key", "cust_no", "display_name", "birth_yr", "email_masked", "primary_phone", "addr", "tier", "valid_from", "valid_to", "is_current", "row_hash"],
    CORE_D_ACCOUNT: ["acct_key", "acct_no", "cust_no", "product_cd", "opened_on", "closed_on", "acct_status", "limit_amt", "ccy", "valid_from", "valid_to", "is_current"],
    CORE_D_PRODUCT: ["product_key", "product_cd", "product_name", "family", "apr", "fee", "active_flag"],
    CORE_D_MERCHANT: ["merchant_key", "merchant_cd", "merchant_name", "mcc", "mcc_group", "city", "region"],
    CORE_D_CALENDAR: ["date_key", "cal_date", "yr", "qtr", "mth", "month_id", "dow", "is_weekend", "is_month_end"],
    CORE_F_TXN: ["txn_ref", "acct_key", "cust_key", "merchant_key", "event_ts", "amt_local", "ccy", "amt_usd", "channel", "txn_kind", "batch_no"],
    CORE_F_LOAN_APP: ["app_ref", "cust_key", "product_key", "channel", "req_amt", "outcome", "decision_hrs", "attrs"],
    CORE_S_ACCOUNT_DAILY: ["acct_key", "cust_key", "product_key", "balance_amt", "limit_amt", "utilisation", "dpd", "acct_status"],
    CORE_V_OPEN_ACCOUNTS: ["acct_key", "acct_no", "cust_no", "product_cd", "opened_on", "limit_amt", "ccy"],
    FT_TXN_WINDOWS: ["cust_key", "txn_cnt_7d", "txn_cnt_30d", "amt_usd_30d", "max_amt_30d", "merchants_30d"],
    FT_ACCOUNT_HEALTH: ["cust_key", "avg_util_30d", "util_trend_90d", "max_dpd_90d"],
    FT_CONTACT_SIGNALS: ["cust_key", "contacts_30d", "complaints_90d", "avg_sentiment_30d", "top_labels"],
    FT_CUSTOMER_PROFILE: ["cust_key", "vendor_score", "tenure_mths", "risk_flags", "feature_map"],
    FT_SCORE_OUTPUT: ["cust_key", "model_ver", "pd_score", "band", "scored_at", "arm"],
    FT_V_LATEST_PROFILE: ["cust_key", "vendor_score", "tenure_mths", "risk_flags", "feature_map", "asof_dt"],
    MART_DAILY_CHANNEL_KPI: ["channel", "txn_kind", "txn_cnt", "amt_usd", "customers"],
    MART_MONTHLY_PRODUCT: ["product_key", "product_name", "open_accts", "new_accts", "balance_total"],
    MART_CUSTOMER_SUMMARY: ["cust_key", "cust_no", "tier", "region", "open_accts", "balance_total", "latest_pd", "band"],
    MART_RISK_BANDS: ["family", "band", "accts", "exposure", "avg_util", "dpd30_cnt"],
    MART_APP_FUNNEL: ["channel", "family", "submitted", "approved", "declined", "approval_rate"],
    MART_V_KPI_BOARD: ["txn_dt", "txn_cnt", "amt_usd", "exposure"],
    AUDIT_RUN_LOG: ["run_id", "job", "status", "started_at", "ended_at", "rows_out", "err_msg"],
    AUDIT_DQ_OUTCOME: ["table_fqn", "checks", "checked_at", "verdict"],
    AUDIT_BATCH_CTRL: ["batch_no", "feed", "business_dt", "state", "row_cnt", "opened_at", "closed_at"],
}

PARTITIONS = {
    RAW_ACCT_MASTER: ["load_dt"],
    RAW_CUST_PROFILE: ["load_dt"],
    RAW_TXN_EVENTS: ["load_dt", "batch_no"],
    RAW_LOAN_APP: ["load_dt"],
    RAW_CONTACT_EVENTS: ["event_dt"],
    RAW_VENDOR_RISK: ["batch_no"],
    STG_ACCT_MASTER: ["load_dt"],
    STG_CUST_PROFILE: ["load_dt"],
    STG_TXN_EVENTS: ["txn_dt", "batch_no"],
    STG_LOAN_APP: ["load_dt"],
    STG_CONTACT_EVENTS: ["event_dt"],
    STG_VENDOR_RISK: ["batch_no"],
    CORE_F_TXN: ["txn_dt"],
    CORE_F_LOAN_APP: ["app_dt"],
    CORE_S_ACCOUNT_DAILY: ["snap_dt"],
    FT_TXN_WINDOWS: ["asof_dt"],
    FT_ACCOUNT_HEALTH: ["asof_dt"],
    FT_CONTACT_SIGNALS: ["asof_dt"],
    FT_CUSTOMER_PROFILE: ["asof_dt"],
    FT_SCORE_OUTPUT: ["score_dt", "model_id"],
    MART_DAILY_CHANNEL_KPI: ["txn_dt"],
    MART_MONTHLY_PRODUCT: ["month_id"],
    MART_RISK_BANDS: ["snap_dt"],
    MART_APP_FUNNEL: ["month_id"],
    AUDIT_RUN_LOG: ["run_dt"],
    AUDIT_DQ_OUTCOME: ["run_dt"],
}

LOCATIONS = {
    RAW_ACCT_MASTER: "/data/landing/acct_master",
    RAW_CUST_PROFILE: "/data/landing/cust_profile",
    RAW_TXN_EVENTS: "/data/landing/txn_events",
    RAW_PRODUCT_REF: "/data/landing/product_ref",
    RAW_LOAN_APP: "/data/landing/loan_app",
    RAW_CONTACT_EVENTS: "/data/landing/contact_events",
    RAW_VENDOR_RISK: "/data/landing/vendor_risk",
    RAW_MERCHANT_REF: "/data/landing/merchant_ref",
    STG_ACCT_MASTER: "/data/curated/stage/acct_master_stg",
    STG_CUST_PROFILE: "/data/curated/stage/cust_profile_stg",
    STG_TXN_EVENTS: "/data/curated/stage/txn_events_stg",
    STG_PRODUCT_REF: "/warehouse/tablespace/managed/hive/synth_stage.db/product_ref_stg",
    STG_LOAN_APP: "/data/curated/stage/loan_app_stg",
    STG_CONTACT_EVENTS: "/data/curated/stage/contact_events_stg",
    STG_VENDOR_RISK: "/data/curated/stage/vendor_risk_stg",
    STG_MERCHANT_REF: "/data/curated/stage/merchant_ref_stg",
    CORE_D_CUSTOMER: "/warehouse/tablespace/managed/hive/synth_core.db/d_customer",
    CORE_D_ACCOUNT: "/warehouse/tablespace/managed/hive/synth_core.db/d_account",
    CORE_D_PRODUCT: "/warehouse/tablespace/managed/hive/synth_core.db/d_product",
    CORE_D_MERCHANT: "/warehouse/tablespace/managed/hive/synth_core.db/d_merchant",
    CORE_D_CALENDAR: "/warehouse/tablespace/managed/hive/synth_core.db/d_calendar",
    CORE_F_TXN: "/warehouse/tablespace/managed/hive/synth_core.db/f_txn",
    CORE_F_LOAN_APP: "/warehouse/tablespace/managed/hive/synth_core.db/f_loan_app",
    CORE_S_ACCOUNT_DAILY: "/warehouse/tablespace/managed/hive/synth_core.db/s_account_daily",
    FT_TXN_WINDOWS: "/user/analytics/features/ft_txn_windows",
    FT_ACCOUNT_HEALTH: "/user/analytics/features/ft_account_health",
    FT_CONTACT_SIGNALS: "/user/analytics/features/ft_contact_signals",
    FT_CUSTOMER_PROFILE: "/user/analytics/features/ft_customer_profile",
    FT_SCORE_OUTPUT: "/user/analytics/features/score_output",
    MART_DAILY_CHANNEL_KPI: "/warehouse/tablespace/external/hive/synth_mart.db/m_daily_channel_kpi",
    MART_MONTHLY_PRODUCT: "/warehouse/tablespace/external/hive/synth_mart.db/m_monthly_product",
    MART_CUSTOMER_SUMMARY: "/warehouse/tablespace/managed/hive/synth_mart.db/m_customer_summary",
    MART_RISK_BANDS: "/warehouse/tablespace/external/hive/synth_mart.db/m_risk_bands",
    MART_APP_FUNNEL: "/warehouse/tablespace/external/hive/synth_mart.db/m_app_funnel",
    AUDIT_RUN_LOG: "/warehouse/tablespace/managed/hive/synth_audit.db/run_log",
    AUDIT_DQ_OUTCOME: "/warehouse/tablespace/managed/hive/synth_audit.db/dq_outcome",
    AUDIT_BATCH_CTRL: "/warehouse/tablespace/managed/hive/synth_audit.db/batch_ctrl",
}


def columns(table, with_partitions=True):
    cols = list(COLUMNS[table])
    if with_partitions:
        cols.extend(PARTITIONS.get(table, []))
    return cols


def schema_of(table):
    return table.split(".", 1)[0]
