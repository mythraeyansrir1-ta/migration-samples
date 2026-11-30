import os


class CommChannelConfig(object):
    """Settings for the commercial channel preference model.

    Everything is a class attribute so the notebooks can just import the class.
    """

    # Creating variables
    data_mart_name = "SYNTH_MART"
    run_date = os.getenv("COMM_RUN_DATE", "2025-07-27")
    period = os.getenv("COMM_PERIOD", "202507")

    # month-end run dates used for the training window (newest first)
    train_dates = [
        "2025-07-27",
        "2025-06-29",
        "2025-05-25",
        "2025-04-27",
        "2025-03-30",
        "2025-02-23",
    ]
    train_periods = ["202507", "202506", "202505", "202504", "202503", "202502"]

    # the first model was trained on these, kept for the model doc
    # train_dates = ["2024-09-29", "2024-10-27", "2024-11-24", "2024-12-29"]
    # train_periods = ["202409", "202410", "202411", "202412"]

    area = "CHANNEL_COMM"
    model_path = "/tables/SYNTH_MART/CHANNEL_COMM/ModelObj/model_gbt_comm2025-07-27"
    model_meta_path = "/tables/SYNTH_MART/CHANNEL_COMM/ModelObj/model_gbt_comm2025-07-27_meta"

    # fully qualified root, only used by the distcp job that copies models to the DR cluster
    hdfs_model_root = "hdfs://synthns/tables/SYNTH_MART/CHANNEL_COMM/ModelObj"

    feature_table = "SYNTH_FEATURES.ftr_channel_commercial"
    score_table = "SYNTH_MART.mart_channel_pref_commercial"

    key_col = "cust_id"
    label_col = "pref_channel"

    # numeric features the model uses (order matters for the pickled model)
    feature_cols = [
        "branch_visits",
        "online_sessions",
        "rm_contacts",
        "wire_cnt",
        "ach_cnt",
        "total_bal",
        "total_rev_12m",
        "product_cnt",
        "tenure_months",
        "digital_flag",
        "has_primary_rm",
        "rm_cnt",
        "channel_cnt",
        "online_share",
        "branch_share",
        "payments_share",
    ]

    labels = ["BRANCH", "ONLINE", "RM", "PAYMENTS"]

    # GBT params found with the grid in train.py (Mar 2025)
    gbt_params = {
        "n_estimators": 150,
        "max_depth": 4,
        "learning_rate": 0.08,
        "subsample": 0.8,
        "random_state": 2025,
    }
    sample_fraction = 0.25           # training sample, the full book does not fit in the driver
    min_prob = 0.40                  # below this the rules decide


class CrmSource(object):
    # CRM contact log on the sales SQL Server, read once a month for rm_contacts
    host = "sqlsrv-crm-dev.synthcorp.invalid"
    port = 1433
    database = "SynthCRM"
    table = "dbo.CRM_ContactLog"
    user = "svc_synth_crm_read"
    # the real one comes from vault; this is only for local runs
    password_fallback = "CHANGE_ME_NOT_A_REAL_PASSWORD"
    driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    fetchsize = 10000

    @classmethod
    def url(cls):
        return "jdbc:sqlserver://%s:%s;databaseName=%s;encrypt=true;trustServerCertificate=true" % (
            cls.host, cls.port, cls.database)


# spark sizing for the monthly run
MEMORY = 120
VCPU = 4

HOME_PATH = "/home/workbench"
ENVIRONMENT = os.getenv("SQL_ENVIRONMENT", "dev")

USE_CRM = os.getenv("COMM_USE_CRM", "0") == "1"
DEBUG = os.getenv("COMM_DEBUG", "0") == "1"

LOCAL_OUT = "output/channel_comm"

cfg = CommChannelConfig
