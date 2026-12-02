# Constants for the drift profile jobs
DRIFT_TABLE = "SYNTH_AUDIT.aud_drift_profiles"
MODEL_NM = "attrition_rfc"

PROFILE_VERSION = 2
# PROFILE_VERSION = 1   # v1 had no null counts

LOCAL_PROFILE_DIR = "output/drift"

# feature groups profiled separately (one json per group)
FEATURE_GROUPS = {
    "balances": ["total_bal", "bal_trend_3m"],
    "credit": ["bureau_score", "utilization_pct"],
    "relationship": ["product_cnt", "total_rev_12m", "digital_flag"],
}

# thresholds for profile_compare
MEAN_SHIFT_WARN = 0.10       # relative
MEAN_SHIFT_ALERT = 0.25
STD_RATIO_WARN = 1.30
NULL_RATE_ALERT = 0.05       # absolute increase

STAT_KEYS = ("count", "nulls", "sum", "sumsq", "min", "max")


# features never profiled (ids, flags with one level)
EXCLUDED = ("cust_id", "period", "attrition_flag")

def all_features():
    out = []
    for cols in FEATURE_GROUPS.values():
        out.extend(cols)
    return out
