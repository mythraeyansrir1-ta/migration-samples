import pytest

pytest.importorskip("pyspark")

from synthmart.scoring import champion_challenger as cc  # noqa: E402


def test_assign_group_extremes():
    assert cc.assign_group(0.0) == cc.CHAMPION
    assert cc.assign_group(1.0) == cc.CHALLENGER


def test_pick_score():
    assert cc.pick_score(0.1, 0.2, cc.CHALLENGER) == 0.2
    assert cc.pick_score(0.1, None, cc.CHALLENGER) == 0.1
    assert cc.pick_score(0.1, 0.2, cc.CHAMPION) == 0.1


def test_assign_groups_only_known_labels(spark):
    df = spark.range(50).withColumnRenamed("id", "customer_sk").selectExpr("customer_sk", "0.1 AS score")
    groups = {r.assignment_group for r in cc.assign_groups(df, 0.5).collect()}
    assert groups <= {cc.CHAMPION, cc.CHALLENGER}
    summary = cc.group_summary(cc.assign_groups(df, 0.0)).collect()
    assert [(r.assignment_group, r.customers) for r in summary] == [(cc.CHAMPION, 50)]
