from synthmart.ml_model import config
from synthmart.ml_model.config import spark_model_config
from synthmart.ml_model.config import spark_model_config as cfg


def test_session_sizing_present():
    # Utils.session_init reads these two
    assert isinstance(config.memory, int) and config.memory > 0
    assert isinstance(config.vcpu, int) and config.vcpu > 0


def test_period_derived_from_run_date():
    assert config.period == config.run_date[:4] + config.run_date[5:7]


def test_model_paths():
    assert spark_model_config.model_path == "/tables/SYNTH_MART/ATTRITION/ModelObj/model_rfc2025-07-27"
    assert spark_model_config.gbt_model_path.endswith("model_gbt2025-07-27")
    assert spark_model_config.pipeline_path.endswith("pipeline_2025-07-27")


def test_registry_token_is_placeholder():
    assert "CHANGE_ME" in config.MODEL_REGISTRY_TOKEN
    assert config.MODEL_REGISTRY_URL.split("/")[2].endswith(".invalid")


def test_band_thresholds():
    assert 0 < config.SCORE_BAND_MED < config.SCORE_BAND_HIGH < 1
    assert config.PSI_WARN < config.PSI_ALERT


def test_dates_sorted_and_contain_scoring_date():
    d = spark_model_config.dates
    assert d == sorted(d)
    assert spark_model_config.scoring_date in d
    assert set(spark_model_config.training_dates) <= set(d)
    assert not set(spark_model_config.training_dates) & set(spark_model_config.holdout_dates)


def test_instance_period():
    c = spark_model_config("2025-06-29")
    assert c.period == "202506"
    assert spark_model_config().run_date == spark_model_config.scoring_date


def test_model_input_path():
    c = spark_model_config("2025-07-27")
    assert c.model_input_path() == "/tables/SYNTH_MART/MODEL_INPUT/FD_MODEL_INPUT_2025-07-27/202507.parquet"
    assert c.model_input_path("2025-06-29").endswith("FD_MODEL_INPUT_2025-06-29/202506.parquet")


def test_repr():
    r = repr(spark_model_config("2025-07-27"))
    assert r.startswith("spark_model_config(run_date=2025-07-27")


def test_hive_tables():
    assert config.model_input_table.endswith(".ftr_model_input")
    assert config.metrics_table.startswith("SYNTH_AUDIT.")


# ------------------------------------------------------------
# moved in from test_config_feature_cols.py
def test_more_than_100_features():
    assert len(cfg.feature_cols) >= 100


def test_no_duplicate_features():
    seen, dups = set(), []
    for c in cfg.feature_cols:
        if c in seen:
            dups.append(c)
        seen.add(c)
    assert dups == []


def test_label_and_key_not_features():
    assert cfg.label_col not in cfg.feature_cols
    assert cfg.key_col not in cfg.feature_cols


def test_sklearn_features_subset():
    # sklearn / shap use a short list, all of it must be in the main list
    assert set(cfg.sklearn_feature_cols) <= set(cfg.feature_cols)


def test_delta_and_monitored_subset():
    assert set(cfg.delta_source_cols) <= set(cfg.feature_cols)
    assert set(cfg.monitored_features) <= set(cfg.feature_cols)


def test_suffix_features_have_base():
    # bureau_score_l1 -> bureau_score must also be a feature
    bases = set(cfg.feature_cols)
    orphans = []
    for c in cfg.feature_cols:
        for suf in ("_l1", "_l2", "_l3", "_d1", "_r3m", "_r6m"):
            if c.endswith(suf) and c[: -len(suf)] not in bases:
                orphans.append(c)
    assert orphans == []


def test_categoricals_not_in_numeric_list():
    assert not set(cfg.categorical_cols) & set(cfg.feature_cols)


def test_rf_and_gbt_params():
    assert cfg.rf_params["numTrees"] >= 100
    assert 0 < cfg.gbt_params["stepSize"] < 1
    assert cfg.chisq_top_features < len(cfg.feature_cols)


# def test_feature_cols_v1_still_supported():
#     # v1 list was removed from the config in 2025-03
#     assert len(cfg.feature_cols_v1) == 8


# ------------------------------------------------------------
def test_holdout_after_training():
    assert max(spark_model_config.training_dates) < min(spark_model_config.holdout_dates)


def test_scoring_period_matches_date():
    c = spark_model_config
    assert c.scoring_period == c.scoring_date[:4] + c.scoring_date[5:7]


def test_hdfs_model_root_points_at_model_dir():
    # full nameservice root only used by the runbook; the jobs use the short /tables paths
    assert config.hdfs_model_root.endswith(spark_model_config.model_path.rsplit("/", 1)[0])


def test_sklearn_file_is_local_pickle():
    assert spark_model_config.sklearn_model_file.startswith("models/")
    assert spark_model_config.sklearn_model_file.endswith(".pkl")


def test_model_version_format():
    v = spark_model_config.model_version
    assert v.startswith("v") and v[1:].replace(".", "").isdigit()


def test_seed_is_run_date_like():
    assert str(config.SEED).startswith("2025")
