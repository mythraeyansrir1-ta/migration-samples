import json

import pytest

pytest.importorskip("pyspark")

from synthmart.channel_model_commercial.eda_checks import EdaChecks


@pytest.fixture
def feat(spark):
    rows = [
        ("C1", 1, 0, None, "ONLINE"),
        ("C2", 2, 0, 3, "BRANCH"),
        ("C3", 3, 5, 3, "ONLINE"),
        ("C4", 4, 8, 3, "ONLINE"),
    ]
    return spark.createDataFrame(rows, "cust_id string, branch_visits int, wire_cnt int, rm_contacts int, pref_channel string")


def test_rows_counted(feat):
    e = EdaChecks(feat, name="unit")
    assert e.n == 4
    assert e.results == {"rows": 4}


def test_null_and_zero_rates(feat):
    e = EdaChecks(feat)
    nulls = e.null_rates()
    assert nulls["rm_contacts"] == 0.25
    assert "pref_channel" not in nulls
    zeros = e.zero_rates()
    assert zeros["wire_cnt"] == 0.5


def test_label_balance(feat):
    e = EdaChecks(feat)
    assert e.label_balance() == {"ONLINE": 3, "BRANCH": 1}


def test_correlations(feat):
    e = EdaChecks(feat)
    high = e.correlations(cols=["branch_visits", "wire_cnt"], thresh=0.5)
    assert high and high[0][:2] == ("branch_visits", "wire_cnt")


def test_type_check(feat):
    e = EdaChecks(feat)
    assert e.type_check({"branch_visits": "int", "wire_cnt": "bigint", "missing": "int"}) == [
        ("wire_cnt", "int", "bigint")]


def test_save(feat, tmp_path):
    e = EdaChecks(feat, name="unit")
    e.label_balance()
    p = e.save(path=str(tmp_path / "eda" / "out.json"))
    data = json.load(open(p))
    assert data["rows"] == 4
    assert data["label_balance"]["ONLINE"] == 3
