# Table names, SQL Server targets and column lists for the IQ loaders.
# Keep the SQL Server column order in sync with the dbo.IQ_* DDL (owned by the app team).
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    DecimalType,
    DateType,
    IntegerType,
    ShortType,
    ByteType,
    FloatType,
)

DATA_MART_NAME = "SYNTH_MART"
AUDIT_DB_NAME = "SYNTH_AUDIT"
HOME_PATH = "/home/workbench"
DEFAULT_RUN_DATE = "2025-07-27"
DEFAULT_PERIOD = "202507"

# ---------------------------------------------------------------------------
# SYNTH_MART tables
# ---------------------------------------------------------------------------
MART_CUSTOMER_SUMMARY = "SYNTH_MART.mart_customer_summary"
MART_PORTFOLIO_SNAPSHOT = "SYNTH_MART.mart_portfolio_snapshot"
MART_ATTRITION_SCORES = "SYNTH_MART.mart_attrition_scores"
MART_NBS_RECOMMENDATIONS = "SYNTH_MART.mart_nbs_recommendations"
MART_CHANNEL_PREF_COMMERCIAL = "SYNTH_MART.mart_channel_pref_commercial"
MART_CHANNEL_PREF_CONSUMER = "SYNTH_MART.mart_channel_pref_consumer"
MART_INSIGHTS_FEED = "SYNTH_MART.mart_insights_feed"
MART_RM_BOOK = "SYNTH_MART.mart_rm_book"
MART_PRODUCT_PENETRATION = "SYNTH_MART.mart_product_penetration"
MART_DEPOSIT_TRENDS = "SYNTH_MART.mart_deposit_trends"
MART_CREDIT_EXPOSURE = "SYNTH_MART.mart_credit_exposure"
MART_REVENUE_ATTRIBUTION = "SYNTH_MART.mart_revenue_attribution"
MART_SHAP_EXPLANATIONS = "SYNTH_MART.mart_shap_explanations"
MART_GREENPRINT_EXTRACT = "SYNTH_MART.mart_greenprint_extract"
MART_SCORE_HISTORY = "SYNTH_MART.mart_score_history"

# ---------------------------------------------------------------------------
# SYNTH_AUDIT tables
# ---------------------------------------------------------------------------
AUD_JOB_RUNS = "SYNTH_AUDIT.aud_job_runs"
AUD_ROW_COUNTS = "SYNTH_AUDIT.aud_row_counts"
AUD_MODEL_METRICS = "SYNTH_AUDIT.aud_model_metrics"
AUD_PSI_CSI = "SYNTH_AUDIT.aud_psi_csi"
AUD_RECONCILIATION = "SYNTH_AUDIT.aud_reconciliation"
# AUD_DRIFT_PROFILES = "SYNTH_AUDIT.aud_drift_profiles"   # not loaded to IQ (json too wide for the app)

# old names before the mart rename, some notebooks still use these
# MART_CUST_SUMM = "SYNTH_MART.cust_summ"
# MART_RM_BOOK_V1 = "SYNTH_MART.rm_book_v1"

# ---------------------------------------------------------------------------
# Hive table -> (SQL Server table, merge proc)
# ---------------------------------------------------------------------------
IQ_TABLE_MAP = {
    MART_CUSTOMER_SUMMARY: ("IQ_CustomerSummary", "usp_IQ_CustomerSummary_Merge"),
    MART_PORTFOLIO_SNAPSHOT: ("IQ_PortfolioSnapshot", "usp_IQ_PortfolioSnapshot_Merge"),
    MART_ATTRITION_SCORES: ("IQ_AttritionScores", "usp_IQ_AttritionScores_Merge"),
    MART_NBS_RECOMMENDATIONS: ("IQ_NextBestSolution", "usp_IQ_NextBestSolution_Merge"),
    MART_CHANNEL_PREF_COMMERCIAL: ("IQ_ChannelPrefCommercial", "usp_IQ_ChannelPrefCommercial_Merge"),
    MART_CHANNEL_PREF_CONSUMER: ("IQ_ChannelPrefConsumer", "usp_IQ_ChannelPrefConsumer_Merge"),
    MART_INSIGHTS_FEED: ("IQ_InsightsFeed", "usp_IQ_InsightsFeed_Merge"),
    MART_RM_BOOK: ("IQ_RMBook", "usp_IQ_RMBook_Merge"),
    MART_PRODUCT_PENETRATION: ("IQ_ProductPenetration", "usp_IQ_ProductPenetration_Merge"),
    MART_DEPOSIT_TRENDS: ("IQ_DepositTrends", "usp_IQ_DepositTrends_Merge"),
    MART_CREDIT_EXPOSURE: ("IQ_CreditExposure", "usp_IQ_CreditExposure_Merge"),
    MART_REVENUE_ATTRIBUTION: ("IQ_RevenueAttribution", "usp_IQ_RevenueAttribution_Merge"),
    MART_SHAP_EXPLANATIONS: ("IQ_ShapExplanations", "usp_IQ_ShapExplanations_Merge"),
    MART_GREENPRINT_EXTRACT: ("IQ_Greenprint", "usp_IQ_Greenprint_Merge"),
    MART_SCORE_HISTORY: ("IQ_ScoreHistory", "usp_IQ_ScoreHistory_Merge"),
    AUD_JOB_RUNS: ("IQ_JobRuns", "usp_IQ_JobRuns_Merge"),
    AUD_MODEL_METRICS: ("IQ_ModelMetrics", "usp_IQ_ModelMetrics_Merge"),
    AUD_PSI_CSI: ("IQ_PsiCsi", "usp_IQ_PsiCsi_Merge"),
    AUD_RECONCILIATION: ("IQ_ReconciliationReport", "usp_IQ_ReconciliationReport_Merge"),
}

# extracts that are not 1:1 with a mart table
IQ_CUSTOMER_360 = ("IQ_Customer360", "usp_IQ_Customer360_Merge")
IQ_DAILY_BALANCES = ("IQ_DailyBalances", "usp_IQ_DailyBalances_Merge")


def iq_target(table_name):
    # returns (sql server table, proc) for a hive table constant
    return IQ_TABLE_MAP[table_name]


# ---------------------------------------------------------------------------
# SQL Server column lists (order matters for the bulk insert)
# ---------------------------------------------------------------------------
IQ_CUSTOMER_SUMMARY_COLS = [
    "cust_id", "CBM", "segment_cd", "total_bal", "total_rev_12m", "product_cnt", "attrition_score",
    "business_date",
]
IQ_PORTFOLIO_SNAPSHOT_COLS = ["CBM", "region_cd", "cust_cnt", "total_bal", "total_rev", "business_date"]
IQ_RM_BOOK_COLS = ["CBM", "cust_id", "rm_role_cd", "book_bal", "book_rev", "business_date"]
IQ_ATTRITION_COLS = ["cust_id", "model_nm", "score", "score_decile", "score_band", "model_version", "run_date"]
IQ_NBS_COLS = ["cust_id", "CBM", "rec_rank", "product_family", "propensity", "reason_cd", "run_date"]
IQ_CHANNEL_COMM_COLS = ["cust_id", "CBM", "pref_channel", "pref_prob", "period"]
IQ_CHANNEL_CONS_COLS = ["cust_id", "pref_channel", "pref_prob", "second_channel", "period"]
IQ_INSIGHTS_COLS = [
    "cust_id", "CBM", "insight_cnt", "top_insight_type", "top_insight_txt", "max_priority",
    "BALANCE", "CREDIT", "DIGITAL", "PRODUCT", "SERVICE", "business_date",
]
IQ_PENETRATION_COLS = ["region_cd", "product_family", "penetration_pct", "cust_cnt", "period"]
IQ_DEPOSIT_TRENDS_COLS = ["cust_id", "CBM", "bal_change_30d", "bal_change_90d", "trend_flag", "trend_rank",
                          "business_date"]
IQ_CREDIT_EXPOSURE_COLS = ["cust_id", "CBM", "total_exposure", "utilization_pct", "risk_band", "util_band", "period"]
IQ_REVENUE_ATTR_COLS = ["cust_id", "product_family", "rev_amt", "attribution_pct", "period"]
IQ_SHAP_COLS = ["cust_id", "model_nm", "feature_1", "shap_1", "feature_2", "shap_2", "feature_3", "shap_3",
                "run_date"]
IQ_GREENPRINT_COLS = ["cust_id", "CBM", "blueprint_section", "metric_nm", "metric_val", "business_date"]
IQ_SCORE_HISTORY_COLS = ["cust_id", "model_nm", "score", "run_date"]
IQ_MODEL_METRICS_COLS = ["model_nm", "model_version", "metric_nm", "metric_val", "run_date"]
IQ_PSI_CSI_COLS = ["model_nm", "feature_nm", "psi_val", "csi_val", "bin_cnt", "stability_flag", "period"]
IQ_JOB_RUNS_COLS = ["job_nm", "run_id", "start_ts", "end_ts", "status_cd", "row_cnt", "business_date"]
IQ_RECON_COLS = ["table_nm", "business_date", "src_cnt", "tgt_cnt", "src_sum", "tgt_sum", "is_match",
                 "expected_cnt", "count_status"]
IQ_C360_COLS = [
    "cust_id", "segment_cd", "age_band", "tenure_band", "product_cnt", "total_bal", "total_rev_12m",
    "digital_flag", "region_cd", "period",
]
IQ_DAILY_BAL_COLS = ["cust_id", "product_family", "business_date", "ledger_bal", "avail_bal", "avg_bal_mtd"]

# key columns per extract, used by the duplicate check in iq_utils
IQ_KEYS = {
    "IQ_CustomerSummary": ["cust_id"],
    "IQ_RMBook": ["CBM", "cust_id", "rm_role_cd"],
    "IQ_PortfolioSnapshot": ["CBM", "region_cd"],
    "IQ_NextBestSolution": ["cust_id", "rec_rank"],
    "IQ_DepositTrends": ["cust_id"],
    "IQ_Customer360": ["cust_id"],
    "IQ_DailyBalances": ["cust_id", "product_family", "business_date"],
}

# ---------------------------------------------------------------------------
# Explicit schemas for the extracts that are built from python rows / pandas
# ---------------------------------------------------------------------------
IQ_PORTFOLIO_SNAPSHOT_SCHEMA = StructType([
    StructField("CBM", StringType(), True),
    StructField("region_cd", StringType(), True),
    StructField("cust_cnt", IntegerType(), True),
    StructField("total_bal", DecimalType(20, 2), True),
    StructField("total_rev", DecimalType(20, 2), True),
    StructField("business_date", StringType(), True),
])

IQ_ATTRITION_SCHEMA = StructType([
    StructField("cust_id", StringType(), False),
    StructField("model_nm", StringType(), True),
    StructField("score", DoubleType(), True),
    StructField("score_decile", ByteType(), True),
    StructField("score_band", StringType(), True),
    StructField("model_version", StringType(), True),
    StructField("run_date", StringType(), True),
])

IQ_PENETRATION_SCHEMA = StructType([
    StructField("region_cd", StringType(), True),
    StructField("product_family", StringType(), True),
    StructField("penetration_pct", FloatType(), True),
    StructField("cust_cnt", IntegerType(), True),
    StructField("period", StringType(), True),
])

IQ_INSIGHTS_PRIORITY_SCHEMA = StructType([
    StructField("insight_type", StringType(), True),
    StructField("priority", ShortType(), True),
    StructField("created_dt", DateType(), True),
])

# run order used by run_all_iq documentation / the scheduler (keep in sync with run_all_iq.JOBS)
IQ_LOAD_ORDER = [
    "IQ_CustomerSummary",
    "IQ_PortfolioSnapshot",
    "IQ_RMBook",
    "IQ_AttritionScores",
    "IQ_ScoreHistory",
    "IQ_ShapExplanations",
    "IQ_NextBestSolution",
    "IQ_ChannelPrefCommercial",
    "IQ_ChannelPrefConsumer",
    "IQ_InsightsFeed",
    "IQ_ProductPenetration",
    "IQ_DepositTrends",
    "IQ_CreditExposure",
    "IQ_RevenueAttribution",
    "IQ_Greenprint",
    "IQ_Customer360",
    "IQ_DailyBalances",
    "IQ_ModelMetrics",
    "IQ_PsiCsi",
    "IQ_ReconciliationReport",
    "IQ_JobRuns",
]

# SQL Server decimal precision per money column (the bulk insert fails on overflow)
IQ_DECIMALS = {
    "total_bal": (18, 2),
    "total_rev_12m": (18, 2),
    "book_bal": (18, 2),
    "book_rev": (18, 2),
    "total_exposure": (20, 2),
    "bal_change_30d": (18, 2),
    "bal_change_90d": (18, 2),
}

# thresholds used by validation helpers
MIN_ROWS = {
    "IQ_CustomerSummary": 1000,
    "IQ_RMBook": 500,
    "IQ_PortfolioSnapshot": 10,
    "IQ_DailyBalances": 10000,
}
MAX_NULL_RATE = 0.05
ROW_COUNT_TOLERANCE = 0.10
