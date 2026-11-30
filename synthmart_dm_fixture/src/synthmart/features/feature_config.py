import os

# Creating variables
data_mart_name = "SYNTH_MART"
run_date = os.getenv("SYNTH_RUN_DATE", "2025-07-27")
period = os.getenv("SYNTH_PERIOD", "202507")

FEATURE_DB = "SYNTH_FEATURES"
CORE_DB = "SYNTH_CORE"
STAGE_DB = "SYNTH_STAGE"

# parquet areas under /tables/<data_mart_name>/
AREA_CREDIT = "CREDIT"
AREA_DEPOSIT = "DEPOSIT"
AREA_REVENUE = "REVENUE"
AREA_C360 = "C360"
AREA_TXN = "TXN"

AREAS = [AREA_CREDIT, AREA_DEPOSIT, AREA_REVENUE, AREA_C360, AREA_TXN]

# month-end run dates (last Sunday) for the rebuild
run_dates = [
    "2025-07-27",
    "2025-06-29",
    "2025-05-25",
    "2025-04-27",
]
periods = ["202507", "202506", "202505", "202504"]

# old run dates, from the 2024 backfill
# run_dates = ["2024-12-29", "2025-01-26", "2025-02-23", "2025-03-30"]
# periods = ["202412", "202501", "202502", "202503"]

# credit thresholds
MIN_BUREAU_SCORE = 300
MAX_BUREAU_SCORE = 850
DPD_BUCKETS = [0, 30, 60, 90, 120]
HIGH_UTIL_PCT = 0.80
UTIL_CAP = 1.5          # anything above this is a bad feed row

# deposit thresholds
PRODUCT_FAMILIES_DEPOSIT = ["DDA", "SAV", "CD"]
TREND_MONTHS = 3
DEPOSIT_TXN_TYPES = ["CR", "DEP", "ACH_CR", "XFER_IN"]
WITHDRAWAL_TXN_TYPES = ["DR", "WD", "POS", "ATM", "ACH_DR"]
MIN_AVG_BAL = 0.01

# revenue
REV_WINDOW_SHORT = 3
REV_WINDOW_LONG = 12
REV_RANK_PARTITION = "segment_cd"

# txn behavior
TXN_LOOKBACK_MONTHS = 3
MAX_TXN_AMT_CAP = 5000000.00

# digital engagement bands (login days per month)
ENGAGEMENT_BANDS = [
    (0, 0, "NONE"),
    (1, 3, "LOW"),
    (4, 11, "MEDIUM"),
    (12, 31, "HIGH"),
]
DIGITAL_CHANNELS = ["MOB", "WEB"]

# customer 360
C360_SEGMENTS = ["COMM", "CONS", "WLTH", "UNK"]
NULL_FILL_NUMERIC = 0
NULL_FILL_STRING = "UNK"

# number of output files per period partition
OUTPUT_FILES = 10

DEBUG = os.getenv("SYNTH_DEBUG", "0") == "1"
