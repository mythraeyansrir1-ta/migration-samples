import pytest

from synthmart.retention_model.spark_model_config import spark_model_config


def test_budget_and_paths():
    cfg = spark_model_config()
    assert (cfg.memory, cfg.vcpu) == (1000, 100)
    assert cfg.data_mart_name == "SYNTH_MART"
    assert cfg.model_path == "/tables/SYNTH_MART/RETAIN/ModelObj/model_rfc2025-07-27"


def test_new_dates_month_starts_newest_first():
    dates = spark_model_config.new_dates
    assert len(dates) == 6
    assert dates == sorted(dates, reverse=True)
    assert all(d.endswith("-01") for d in dates)


def test_model_column_lists():
    cfg = spark_model_config
    # cust_key + 5 categorical + 25 numeric + label: 30 model inputs
    assert len(cfg.columns) == 32
    assert cfg.columns[0] == "cust_key" and cfg.columns[-1] == "label"
    assert cfg.columns[1:6] == cfg.ccols and cfg.columns[6:-1] == cfg.ncols
    assert len(cfg.ccols) == 5 and len(cfg.ncols) == 25


def test_score_output_columns():
    cols = spark_model_config.score_output_columns
    assert len(cols) == 38
    assert cols[:6] == ["cust_key", "rawprediction", "probability", "prediction", "prob0", "prob1"]
    assert cols[-2:] == ["risk_flag", "business_date"]


def test_scoring_and_training_columns():
    cfg = spark_model_config
    assert len(cfg.scoring_columns) == 500
    assert len(set(cfg.scoring_columns)) == 500
    extra = [c for c in cfg.training_columns if c not in cfg.scoring_columns]
    assert sorted(extra) == sorted(["rev_7", "rev_8", "rev_9", "rev_10", "avg_bck", "avg_fwd", "per_dec",
                                    "target_label"])


def test_alternative_lists_kept():
    assert len(spark_model_config.model_ccolumns) == 32
    assert len(spark_model_config.model_nCols) > 600
