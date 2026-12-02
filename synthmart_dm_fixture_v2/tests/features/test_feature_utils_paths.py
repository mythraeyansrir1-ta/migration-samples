import pytest
pytest.importorskip("pyspark")
from synthmart.features.feature_utils import (
    build_parquet_path,
    prior_periods,
    period_in_list_sql,
    set_feature_conf,
    timer,
)
from synthmart.features import feature_config as cfg


def test_build_parquet_path_credit():
    p = build_parquet_path("SYNTH_MART", "CREDIT", "2025-07-27", "202507")
    assert p == "/tables/SYNTH_MART/CREDIT/FD_CREDIT_2025-07-27/202507.parquet"


def test_build_parquet_path_all_areas():
    for area in cfg.AREAS:
        p = build_parquet_path(cfg.data_mart_name, area, cfg.run_date, cfg.period)
        assert p.startswith("/tables/SYNTH_MART/" + area + "/FD_" + area + "_")
        assert p.endswith(".parquet")


def test_build_parquet_path_non_string_args():
    # str() everywhere, so ints and None don't blow up (None was a real bug in 2024)
    assert build_parquet_path("M", "X", None, 202507) == "/tables/M/X/FD_X_None/202507.parquet"


def test_no_nameservice_in_paths():
    p = build_parquet_path("SYNTH_MART", "C360", "2025-07-27", "202507")
    assert "synthns" not in p
    assert p.startswith("/")


def test_prior_periods():
    assert prior_periods("202502", 3) == ["202502", "202501", "202412"]
    assert prior_periods("202507", 1) == ["202507"]


def test_period_in_list_sql():
    assert period_in_list_sql(["202507", "202506"]) == "('202507','202506')"
    assert period_in_list_sql([]) == "()"


def test_set_feature_conf_records(fake_spark):
    set_feature_conf(fake_spark)
    assert fake_spark.conf.values == {"spark.sql.shuffle.partitions": "400"}


def test_timer(capsys):
    done = timer("stage_x")
    done()
    assert "stage_x finished in" in capsys.readouterr().out


# def test_build_parquet_path_hdfs_prefix():
#     # we dropped the nameservice prefix in 2025-03
#     assert build_parquet_path(...).startswith("hdfs")


# ------------------------------------------------------------
# moved in from test_feature_config.py
def test_areas():
    assert cfg.AREAS == ["CREDIT", "DEPOSIT", "REVENUE", "C360", "TXN"]


def test_run_dates_line_up_with_periods():
    assert len(cfg.run_dates) == len(cfg.periods)
    for rd, p in zip(cfg.run_dates, cfg.periods):
        assert rd[:4] + rd[5:7] == p


def test_bureau_range():
    assert cfg.MIN_BUREAU_SCORE < cfg.MAX_BUREAU_SCORE
    assert cfg.MIN_BUREAU_SCORE == 300


def test_dpd_buckets_sorted():
    assert cfg.DPD_BUCKETS == sorted(cfg.DPD_BUCKETS)
    assert cfg.DPD_BUCKETS[0] == 0


def test_engagement_bands_contiguous():
    bands = cfg.ENGAGEMENT_BANDS
    for (lo1, hi1, _), (lo2, hi2, _) in zip(bands, bands[1:]):
        assert lo2 == hi1 + 1
    assert bands[-1][1] == 31


def test_deposit_and_withdrawal_types_disjoint():
    assert not set(cfg.DEPOSIT_TXN_TYPES) & set(cfg.WITHDRAWAL_TXN_TYPES)


def test_db_names_upper():
    for name in (cfg.FEATURE_DB, cfg.CORE_DB, cfg.STAGE_DB, cfg.data_mart_name):
        assert name == name.upper()
        assert name.startswith("SYNTH_")


def test_null_fills():
    assert cfg.NULL_FILL_NUMERIC == 0
    assert cfg.NULL_FILL_STRING == "UNK"


def test_debug_flag_default():
    # SYNTH_DEBUG is not set in CI
    assert cfg.DEBUG in (True, False)
