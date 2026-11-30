import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_commercial import build_features as bf


@pytest.mark.parametrize("p,prev", [("202507", "202506"), ("202501", "202412"), ("202512", "202511")])
def test_prev_period(p, prev):
    assert bf.prev_period(p) == prev


def test_out_cols():
    assert bf.OUT_COLS[0] == "cust_id"
    assert "pref_channel" in bf.OUT_COLS


@pytest.fixture
def final(spark):
    rows = [
        ("C1", "ONLINE", "ONLINE", 1, 9, 0, 0, 0),
        ("C2", "BRANCH", "RM", 5, 1, 1, 0, 0),
        ("C3", "UNK", "UNK", 0, 0, 0, 0, 0),
        ("C4", "PAYMENTS", "PAYMENTS", 0, 1, 0, 20, 4),
    ]
    cols = ["cust_id", "pref_channel", "rule_channel", "branch_visits", "online_sessions", "rm_contacts",
            "wire_cnt", "ach_cnt"]
    return spark.createDataFrame(rows, cols)


def test_rule_agreement(final):
    # UNK rows are left out: 2 of 3 agree
    assert bf.rule_agreement(final) == pytest.approx(2 / 3.0)


def test_rule_agreement_empty(final):
    assert bf.rule_agreement(final.where("pref_channel = 'UNK'")) == 0.0


def test_activity_profile_runs(final, capsys):
    bf.activity_profile(final)
    out = capsys.readouterr().out
    assert "100_PLUS" not in out
    assert "activity" in out


def test_feature_shift_previous_query(fake_spark):
    fs = bf.FeatureShift(fake_spark, "202501")
    assert fs.prev == "202412"
    fs.previous()
    q = fake_spark.statements[0]
    assert "period = '202412'" in q
    assert "ftr_channel_commercial" in q


def test_feature_shift_mean_shift(spark, final, fake_spark_cls):
    prev = spark.createDataFrame([("C1", 1, 1, 0, 0, "ONLINE")],
                                 ["cust_id", "prev_branch", "prev_online", "prev_rm", "prev_pay", "prev_pref"])

    class _S(fake_spark_cls):
        def sql(self, stmt):
            return prev

    res = bf.FeatureShift(_S(), "202507").mean_shift(final)
    # rm and payments were 0 last month -> None
    assert res["rm"] is None and res["payments"] is None
    assert res["branch"] == pytest.approx(0.5)
