from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from synthmart.ml_model.scoring import score_attrition as sa


def test_paths():
    assert sa.model_input_path("2025-07-27", "202507").endswith("/MODEL_INPUT/FD_MODEL_INPUT_2025-07-27/202507.parquet")
    assert sa.scores_path("2025-07-27", "202507") == "/tables/SYNTH_MART/SCORES/FD_SCORES_2025-07-27/202507.parquet"


def test_expected_band_mix_sums_to_one():
    mix = sa.expected_band_mix()
    assert sum(mix.values()) == pytest.approx(1.0)
    assert set(mix) == {"HIGH", "MEDIUM", "LOW"}


def test_tables():
    assert sa.SCORES_TABLE.endswith("mart_attrition_scores")
    assert sa.HISTORY_TABLE.endswith("mart_score_history")


def test_add_deciles(spark):
    df = spark.createDataFrame([("C%02d" % i, i / 20.0) for i in range(20)], ["cust_id", "score"])
    out = sa.add_deciles(df)
    top = out.orderBy("score", ascending=False).first()
    assert top["score_decile"] == 1
    assert dict(out.dtypes)["score_decile"] == "tinyint"


def test_prepare_fills_and_casts(spark):
    df = spark.createDataFrame(
        [("C1", None, Decimal("5.00"), None, "NE", None, 1)],
        "cust_id string, bureau_score int, total_bal decimal(18,2), segment_cd string, region_cd string, "
        "engagement_band string, attrition_flag int")
    r = sa.prepare(df).first()
    assert r["bureau_score"] == -999
    assert r["total_bal"] == 5.0
    assert r["segment_cd"] == "UNK"
    assert r["engagement_band"] == "NONE"
    assert r["attrition_flag"] == 1


def test_band_mix_check_always_true(spark, capsys):
    df = spark.createDataFrame([("C1", "HIGH")] * 10, ["cust_id", "score_band"])
    assert sa.band_mix_check(df) is True
    assert "band LOW share" in capsys.readouterr().out
