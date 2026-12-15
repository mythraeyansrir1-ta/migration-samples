# Table names, SQL Server targets and column lists for the IQ loaders.
# Keep the SQL Server column order in sync with the dbo.IQ_* DDL (owned by the app team).
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    DecimalType,
    DateType,
    LongType,
    TimestampType,
    ShortType,
    ByteType,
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
MART_ATTRITION_SCORES = "SYNTH_MART.mart_attrition_scores"
MART_RM_BOOK = "SYNTH_MART.mart_rm_book"
MART_SHAP_EXPLANATIONS = "SYNTH_MART.mart_shap_explanations"
MART_SCORE_HISTORY = "SYNTH_MART.mart_score_history"
# MART_PORTFOLIO_SNAPSHOT = "SYNTH_MART.mart_portfolio_snapshot"   # screen retired 2024-11
# MART_NBS_RECOMMENDATIONS = "SYNTH_MART.mart_nbs_recommendations"

# ---------------------------------------------------------------------------
# SYNTH_AUDIT tables
# ---------------------------------------------------------------------------
AUD_JOB_RUNS = "SYNTH_AUDIT.aud_job_runs"
AUD_MODEL_METRICS = "SYNTH_AUDIT.aud_model_metrics"
AUD_PSI_CSI = "SYNTH_AUDIT.aud_psi_csi"
AUD_DRIFT_PROFILES = "SYNTH_AUDIT.aud_drift_profiles"   # not loaded to IQ (json too wide for the app)

# old names before the mart rename, some notebooks still use these
# MART_CUST_SUMM = "SYNTH_MART.cust_summ"
# MART_RM_BOOK_V1 = "SYNTH_MART.rm_book_v1"

# ---------------------------------------------------------------------------
# Hive table -> (SQL Server table, merge proc)
# ---------------------------------------------------------------------------
IQ_TABLE_MAP = {
    MART_CUSTOMER_SUMMARY: ("IQ_CustomerSummary", "usp_IQ_CustomerSummary_Merge"),
    MART_ATTRITION_SCORES: ("IQ_AttritionScores", "usp_IQ_AttritionScores_Merge"),
    MART_RM_BOOK: ("IQ_RMBook", "usp_IQ_RMBook_Merge"),
    MART_SHAP_EXPLANATIONS: ("IQ_ShapExplanations", "usp_IQ_ShapExplanations_Merge"),
    MART_SCORE_HISTORY: ("IQ_ScoreHistory", "usp_IQ_ScoreHistory_Merge"),
    AUD_JOB_RUNS: ("IQ_JobRuns", "usp_IQ_JobRuns_Merge"),
    AUD_MODEL_METRICS: ("IQ_ModelMetrics", "usp_IQ_ModelMetrics_Merge"),
    # AUD_PSI_CSI: ("IQ_PsiCsi", "usp_IQ_PsiCsi_Merge"),     # paused, app screen being rebuilt
}

# extracts that are not 1:1 with a mart table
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
IQ_RM_BOOK_COLS = ["CBM", "cust_id", "rm_role_cd", "book_bal", "book_rev", "business_date"]
IQ_ATTRITION_COLS = ["cust_id", "model_nm", "score", "score_decile", "score_band", "model_version", "run_date"]
IQ_SHAP_COLS = ["cust_id", "model_nm", "feature_1", "shap_1", "feature_2", "shap_2", "feature_3", "shap_3",
                "run_date"]
IQ_SCORE_HISTORY_COLS = ["cust_id", "model_nm", "score", "run_date"]
IQ_MODEL_METRICS_COLS = ["model_nm", "model_version", "metric_nm", "metric_val", "run_date"]
IQ_JOB_RUNS_COLS = ["job_nm", "run_id", "start_ts", "end_ts", "status_cd", "row_cnt", "business_date"]
IQ_DAILY_BAL_COLS = ["cust_id", "product_family", "business_date", "ledger_bal", "avail_bal", "avg_bal_mtd"]

# key columns per extract, used by the duplicate checks in the loaders
IQ_KEYS = {
    "IQ_CustomerSummary": ["cust_id"],
    "IQ_RMBook": ["CBM", "cust_id", "rm_role_cd"],
    "IQ_AttritionScores": ["cust_id", "model_nm"],
    "IQ_ShapExplanations": ["cust_id", "model_nm"],
    "IQ_DailyBalances": ["cust_id", "product_family", "business_date"],
}

# ---------------------------------------------------------------------------
# Explicit schemas for the extracts that are built from python rows / pandas
# ---------------------------------------------------------------------------
IQ_ATTRITION_SCHEMA = StructType([
    StructField("cust_id", StringType(), False),
    StructField("model_nm", StringType(), True),
    StructField("score", DoubleType(), True),
    StructField("score_decile", ByteType(), True),
    StructField("score_band", StringType(), True),
    StructField("model_version", StringType(), True),
    StructField("run_date", StringType(), True),
])

IQ_CUSTOMER_SUMMARY_SCHEMA = StructType([
    StructField("cust_id", StringType(), False),
    StructField("CBM", StringType(), True),
    StructField("segment_cd", StringType(), True),
    StructField("total_bal", DecimalType(18, 2), True),
    StructField("total_rev_12m", DecimalType(18, 2), True),
    StructField("product_cnt", ShortType(), True),
    StructField("attrition_score", DoubleType(), True),
    StructField("business_date", StringType(), True),
])

# rows the loader appends to SYNTH_AUDIT.aud_job_runs (same order as the catalog)
JOB_RUN_SCHEMA = StructType([
    StructField("job_nm", StringType(), False),
    StructField("run_id", StringType(), False),
    StructField("start_ts", TimestampType(), True),
    StructField("end_ts", TimestampType(), True),
    StructField("status_cd", StringType(), True),
    StructField("row_cnt", LongType(), True),
    StructField("business_date", StringType(), True),
])

# status codes in aud_job_runs: S = started, C = completed, F = failed, R = rerun requested
JOB_STATUS = {"started": "S", "completed": "C", "failed": "F", "rerun": "R"}

# run order used by run_iq_loads (keep in sync with run_iq_loads.JOBS)
IQ_LOAD_ORDER = [
    "IQ_CustomerSummary",
    "IQ_RMBook",
    "IQ_AttritionScores",
    "IQ_ScoreHistory",
    "IQ_ShapExplanations",
    "IQ_DailyBalances",
    "IQ_ModelMetrics",
    "IQ_JobRuns",
]

# SQL Server decimal precision per money column (the bulk insert fails on overflow)
IQ_DECIMALS = {
    "total_bal": (18, 2),
    "total_rev_12m": (18, 2),
    "book_bal": (18, 2),
    "book_rev": (18, 2),
    "ledger_bal": (18, 2),
    "avail_bal": (18, 2),
}

# thresholds used by validation helpers
MIN_ROWS = {
    "IQ_CustomerSummary": 1000,
    "IQ_RMBook": 500,
    "IQ_DailyBalances": 10000,
}
MAX_NULL_RATE = 0.05
ROW_COUNT_TOLERANCE = 0.10
