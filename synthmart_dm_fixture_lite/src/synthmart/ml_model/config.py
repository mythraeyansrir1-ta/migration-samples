import os
import datetime

# Creating variables
# NOTE: memory / vcpu are read by ml_utils.session_init -> launch_spark(memory, vcpu)
# (the Utils/ package was folded into ml_model/ml_utils.py in 2025-08)
memory = 200
vcpu = 10

data_mart_name = "SYNTH_MART"
run_date = os.getenv("SYNTH_RUN_DATE", "2025-07-27")
period = run_date[:4] + run_date[5:7]

# old defaults, kept for the backfill notebooks
# run_date = "2025-06-29"
# period = "202506"

environment = os.getenv("SQL_ENVIRONMENT", "dev")
home_path = "/home/workbench"

# model registry (placeholder - the real token lives in the vault, never commit it)
MODEL_REGISTRY_URL = "https://model-registry.synthcorp.invalid/api/v2"
MODEL_REGISTRY_TOKEN = "CHANGE_ME_NOT_A_REAL_TOKEN"
MODEL_REGISTRY_USER = "svc_synth_model_dev"

# full nameservice root, only used by the hdfs dfs -du check in the monthly runbook
hdfs_model_root = "hdfs://synthns/tables/SYNTH_MART/ATTRITION/ModelObj"

# thresholds
SCORE_BAND_HIGH = 0.65
SCORE_BAND_MED = 0.35
MIN_ROWS_TRAIN = 50000
PSI_ALERT = 0.25
PSI_WARN = 0.10
N_DECILES = 10
SEED = 20250727

# Hive tables used by the model stages
model_input_table = "SYNTH_FEATURES.ftr_model_input"
delta_table = "SYNTH_FEATURES.ftr_delta_features"
scores_table = "SYNTH_MART.mart_attrition_scores"
metrics_table = "SYNTH_AUDIT.aud_model_metrics"
# history_table = "SYNTH_MART.mart_score_history"     # score_attrition / monitoring keep their own constant


def _today():
    return datetime.date.today().strftime("%Y-%m-%d")


class spark_model_config:

    # run dates for the feature build loop (month-end business dates)
    dates = [
        "2025-02-23",
        "2025-03-30",
        "2025-04-27",
        "2025-05-25",
        "2025-06-29",
        "2025-07-27",
    ]

    # dates = [
    #     "2024-09-29",
    #     "2024-10-27",
    #     "2024-11-24",
    #     "2024-12-29",
    #     "2025-01-26",
    #     "2025-02-23",
    # ]

    # dates = ["2024-06-30", "2024-07-28", "2024-08-25"]

    training_dates = ["2025-04-27", "2025-05-25", "2025-06-29"]
    holdout_dates = ["2025-07-27"]

    scoring_date = "2025-07-27"
    scoring_period = "202507"

    data_mart_name = "SYNTH_MART"

    model_path = "/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2025-07-27"
    gbt_model_path = "/tables/SYNTH_MART/ATTRITION/ModelObj/model_gbt2025-07-27"
    pipeline_path = "/tables/SYNTH_MART/ATTRITION/ModelObj/pipeline_2025-07-27"
    # model_path = "/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2025-04-27"
    # pipeline_path = "/tables/SYNTH_MART/ATTRITION/ModelObj/pipeline_2025-04-27"

    sklearn_model_file = "models/attrition_rf_v3.pkl"
    # sklearn_model_file = "models/attrition_rf_v2.pkl"
    plot_dir = "output/plots"

    model_nm = "attrition_rfc"
    model_version = "v3.2"

    label_col = "attrition_flag"
    key_col = "cust_id"
    period_col = "period"

    categorical_cols = ["segment_cd", "region_cd", "engagement_band", "top_channel_cd"]
    # categorical_cols = ["segment_cd", "region_cd", "engagement_band"]     # before 2025-08

    feature_cols = [
        # credit
        "bureau_score",
        "bureau_score_l1",
        "bureau_score_l2",
        "bureau_score_d1",
        "utilization_pct",
        "utilization_pct_l1",
        "utilization_pct_r3m",
        "utilization_pct_d1",
        "dpd_max",
        "dpd_max_l1",
        "dpd_max_r3m",
        "loan_bal",
        "loan_bal_l1",
        "loan_bal_r3m",
        "loan_bal_d1",
        "card_bal",
        "card_bal_l1",
        "card_bal_r3m",
        "card_bal_d1",
        "credit_limit",
        "credit_limit_l1",
        # deposits
        "dda_avg_bal",
        "dda_avg_bal_l1",
        "dda_avg_bal_l2",
        "dda_avg_bal_l3",
        "dda_avg_bal_r3m",
        "dda_avg_bal_r6m",
        "dda_avg_bal_d1",
        "sav_avg_bal",
        "sav_avg_bal_l1",
        "sav_avg_bal_l2",
        "sav_avg_bal_r3m",
        "sav_avg_bal_r6m",
        "sav_avg_bal_d1",
        "cd_avg_bal",
        "cd_avg_bal_l1",
        "cd_avg_bal_r3m",
        "cd_avg_bal_d1",
        "bal_trend_3m",
        "bal_trend_3m_l1",
        "deposit_cnt",
        "deposit_cnt_l1",
        "deposit_cnt_r3m",
        "withdrawal_cnt",
        "withdrawal_cnt_l1",
        "withdrawal_cnt_r3m",
        "net_flow_cnt",
        # revenue
        "nii_3m",
        "nii_3m_l1",
        "nii_3m_d1",
        "fee_3m",
        "fee_3m_l1",
        "fee_3m_d1",
        "total_rev_12m",
        "total_rev_12m_l1",
        "total_rev_12m_d1",
        "rev_rank",
        "rev_rank_l1",
        # customer 360
        "age_yrs",
        "tenure_months",
        "product_cnt",
        "product_cnt_l1",
        "product_cnt_l3",
        "product_cnt_d1",
        "total_bal",
        "total_bal_l1",
        "total_bal_l2",
        "total_bal_l3",
        "total_bal_r3m",
        "total_bal_r6m",
        "total_bal_d1",
        "total_bal_pct_chg",
        "digital_flag",
        "digital_flag_l1",
        # transactions
        "avg_txn_amt",
        "avg_txn_amt_l1",
        "avg_txn_amt_r3m",
        "txn_cnt_3m",
        "txn_cnt_3m_l1",
        "txn_cnt_3m_d1",
        "max_txn_amt",
        "max_txn_amt_l1",
        "merchant_div_idx",
        "merchant_div_idx_l1",
        # digital
        "login_days",
        "login_days_l1",
        "login_days_r3m",
        "mobile_share",
        "mobile_share_l1",
        # channel usage (core_channel_usage_monthly, pivoted by channel_cd)
        "total_sessions",
        "channel_txn_cnt",
        "mobile_sessions",
        "web_sessions",
        "branch_sessions",
        "atm_txn_cnt",
        "call_cnt",
        # "branch_visits",      # came from the commercial channel model features, retired 2025-08
        # "online_sessions",
        # holdings
        "dep_holding_flag",
        "card_holding_flag",
        "loan_holding_flag",
        "inv_holding_flag",
        "closed_acct_cnt_3m",
        "end_bal_min_3m",
        "end_bal_max_3m",
        # ratios
        "card_util_ratio",
        "loan_to_dep_ratio",
        "fee_to_rev_ratio",
        "bal_per_product",
    ]

    # feature_cols_v1 = ["bureau_score", "utilization_pct", "dda_avg_bal", "sav_avg_bal",
    #                    "total_bal", "product_cnt", "tenure_months", "digital_flag"]

    # small set used by the sklearn model and SHAP (sklearn cannot take the vector column)
    sklearn_feature_cols = [
        "total_bal",
        "product_cnt",
        "bureau_score",
        "utilization_pct",
        "bal_trend_3m",
        "total_rev_12m",
        "digital_flag",
        "total_bal_d1",
        "product_cnt_d1",
        "utilization_pct_d1",
    ]

    # features compared month over month by delta_features
    delta_source_cols = [
        "total_bal",
        "product_cnt",
        "bureau_score",
        "utilization_pct",
        "bal_trend_3m",
        "total_rev_12m",
    ]

    # monitoring
    psi_bins = 10
    monitored_features = ["total_bal", "bureau_score", "utilization_pct", "bal_trend_3m", "total_rev_12m"]

    rf_params = {
        "numTrees": 200,
        "maxDepth": 8,
        "maxBins": 64,
        "minInstancesPerNode": 25,
        "featureSubsetStrategy": "sqrt",
        "subsamplingRate": 0.8,
    }

    gbt_params = {
        "maxIter": 60,
        "maxDepth": 5,
        "stepSize": 0.08,
        "subsamplingRate": 0.8,
    }

    chisq_top_features = 40

    def __init__(self, run_date=None):
        self.run_date = run_date or spark_model_config.scoring_date
        self.period = self.run_date[:4] + self.run_date[5:7]

    def model_input_path(self, run_date=None, period=None):
        rd = run_date or self.run_date
        pr = period or (rd[:4] + rd[5:7])
        return "/tables/" + str(self.data_mart_name) + "/MODEL_INPUT/FD_MODEL_INPUT_" + str(rd) + "/" + str(pr) + ".parquet"

    def __repr__(self):
        return "spark_model_config(run_date=%s, n_features=%d)" % (self.run_date, len(self.feature_cols))
