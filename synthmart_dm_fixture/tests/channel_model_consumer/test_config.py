from synthmart.channel_model_consumer import config


def test_paths_and_tables():
    assert config.ovr_model_path == "/tables/SYNTH_MART/CHANNEL_CONS/ModelObj/model_ovr_cons2025-07-27"
    assert config.rf_pickle_path == "models/channel_consumer_rf.pkl"
    assert config.ftr_table.split(".")[0] == "SYNTH_FEATURES"
    assert config.score_table.split(".")[0] == "SYNTH_MART"


def test_train_periods_consecutive():
    ps = config.train_periods
    for a, b in zip(ps, ps[1:]):
        assert int(b) - int(a) in (1, 89)


def test_feature_cols_unique():
    assert len(config.feature_cols) == len(set(config.feature_cols))


def test_fractions():
    assert 0 < config.test_fraction < 0.5
    assert 0 <= config.blend_weight_rf <= 1
    assert config.min_rows_per_class < config.max_rows_per_class


def test_area():
    assert config.area == "CHANNEL_CONS"
    assert config.key_col == "cust_id"


def test_run_date_and_period_default():
    # env vars CONS_RUN_DATE / CONS_PERIOD not set in CI
    assert config.run_date[:4] + config.run_date[5:7] == config.period
