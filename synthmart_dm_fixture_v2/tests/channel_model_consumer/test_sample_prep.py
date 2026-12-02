import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_consumer import sample_prep as sp
from synthmart.channel_model_consumer import config
from synthmart.channel_model_consumer.constants import CHANNEL_TO_IDX


@pytest.fixture
def labelled(spark):
    rows = [("C%03d" % i, "202505", ["MOB", "WEB", "BR", "XX"][i % 4]) for i in range(40)]
    return spark.createDataFrame(rows, ["cust_id", "feat_period", "next_pref"])


def test_add_label_index_drops_unknown(labelled):
    out = sp.add_label_index(labelled)
    assert out.count() == 30
    r = out.where("next_pref = 'BR'").first()
    assert r[config.label_idx_col] == CHANNEL_TO_IDX["BR"]


def test_split_by_customer_is_disjoint(labelled):
    train, test = sp.split_by_customer(labelled, test_fraction=0.3, seed=7)
    a = {r["cust_id"] for r in train.take(100)}
    b = {r["cust_id"] for r in test.take(100)}
    assert not a & b
    assert len(a) + len(b) == 40


def test_split_is_deterministic(labelled):
    t1, _ = sp.split_by_customer(labelled, seed=7)
    t2, _ = sp.split_by_customer(labelled, seed=7)
    assert sorted(r[0] for r in t1.take(100)) == sorted(r[0] for r in t2.take(100))


def test_latest_per_customer(spark):
    df = spark.createDataFrame([("C1", "202504"), ("C1", "202505"), ("C2", "202505")], ["cust_id", "feat_period"])
    assert sp.latest_per_customer(df).count() == 2


def test_period_mix(labelled):
    assert sp.period_mix(labelled) == {"202505": 40}


def test_drop_constant(spark):
    df = spark.createDataFrame([(1, 0), (2, 0)], ["a", "call_cnt"])
    assert sp.drop_constant(df, ["a", "call_cnt"]) == ["a"]


def test_shuffle_cols_seeded():
    cols = ["a", "b", "c", "d", "e"]
    assert sp.shuffle_cols(cols, seed=1) == sp.shuffle_cols(cols, seed=1)
    assert sorted(sp.shuffle_cols(cols, seed=1)) == cols


def test_balance_classes_keeps_small(labelled):
    out = sp.balance_classes(labelled, max_rows=1000, min_rows=1, seed=3)
    # every class is below max_rows -> fraction 1.0 everywhere
    assert out.count() == 40


def test_class_counts(labelled):
    counts = sp.class_counts(labelled)
    assert counts == {"MOB": 10, "WEB": 10, "BR": 10, "XX": 10}


def test_balance_classes_downsamples(labelled):
    out = sp.balance_classes(labelled, max_rows=5, min_rows=1, seed=11)
    # sampleBy is approximate; with 10 rows per class and fraction 0.5 we land well under 40
    assert out.count() < 40


def test_drop_constant_all_constant(spark):
    df = spark.createDataFrame([(0, 1), (0, 1)], ["a", "b"])
    assert sp.drop_constant(df, ["a", "b"]) == []
