import os

# consumer channel model settings (module level, no classes - the notebooks do `from config import *`)

data_mart_name = "SYNTH_MART"
run_date = os.getenv("CONS_RUN_DATE", "2025-07-27")
period = os.getenv("CONS_PERIOD", "202507")

area = "CHANNEL_CONS"

# periods used for training, label is the next month's preferred channel
train_periods = ["202502", "202503", "202504", "202505", "202506", "202507"]
# train_periods = ["202410", "202411", "202412", "202501"]

ftr_table = "SYNTH_FEATURES.ftr_channel_consumer"
score_table = "SYNTH_MART.mart_channel_pref_consumer"

ovr_model_path = "/tables/SYNTH_MART/CHANNEL_CONS/ModelObj/model_ovr_cons2025-07-27"
rf_pickle_path = "models/channel_consumer_rf.pkl"
plot_dir = "output/plots"

key_col = "cust_id"
label_col = "pref_channel"
label_idx_col = "label"

feature_cols = [
    "mobile_sessions",
    "web_sessions",
    "atm_txn_cnt",
    "branch_txn_cnt",
    "call_cnt",
    "txn_cnt",
    "txn_amt",
    "debit_cnt",
    "credit_cnt",
    "mobile_share",
    "web_share",
    "atm_share",
    "branch_share",
    "call_share",
    "active_channels",
    "event_days",
]

# logistic regression inside the one-vs-rest
lr_params = {
    "maxIter": 50,
    "regParam": 0.01,
    "elasticNetParam": 0.0,
}

# sklearn random forest (champion/challenger with the spark model)
rf_params = {
    "n_estimators": 200,
    "max_depth": 12,
    "min_samples_leaf": 20,
    "class_weight": "balanced_subsample",
    "n_jobs": 4,
    "random_state": 42,
}

# training sample size per class (classes are very unbalanced, CALL is tiny)
max_rows_per_class = 150000
min_rows_per_class = 5000
test_fraction = 0.2
seed = 42

# score thresholds
min_confidence = 0.30
blend_weight_rf = 0.5        # 0 = spark model only, 1 = rf only

# event windows
event_lookback_days = 31

memory = 80
vcpu = 4

home_path = "/home/workbench"
environment = os.getenv("SQL_ENVIRONMENT", "dev")
debug = os.getenv("CONS_DEBUG", "0") == "1"

# output locations for reports
report_dir = "output"
model_card_dir = "output"
