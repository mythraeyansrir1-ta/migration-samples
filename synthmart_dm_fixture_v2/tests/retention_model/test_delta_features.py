import sys
from unittest.mock import MagicMock

import pytest

from .mock_helpers import SparkMock, install_mocks, load_module, real_config_class, rm_file

_MOCKED = [
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
    "pyspark.sql.types",
]

COLS = (["cust_key"] + ["DD_ls_dpm_balavg_" + str(i) for i in range(1, 13)]
        + ["ods_tramt" + str(i) for i in range(6)]
        + ["no_of_products_" + str(i) for i in range(1, 7)]
        + ["rev_" + str(i) for i in range(1, 7)])


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    mocks["pyspark"].sql = mocks["pyspark.sql"]
    mocks["pyspark.sql"].functions = mocks["pyspark.sql.functions"]
    mod = load_module(rm_file("delta_features.py"))
    return mod, mocks


def _mock_frame(columns):
    data = SparkMock(name="data")
    data.columns = list(columns)
    data.withColumn.return_value = data
    return data


def test_module_loads(monkeypatch):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, "create_delta_features")
    assert hasattr(mod, "delta_column_names")


def test_mocked_frame_gets_every_delta_column(monkeypatch):
    mod, mocks = _load(monkeypatch)
    data = _mock_frame(COLS)
    out = mod.create_delta_features(data, "2023-05-31")
    added = [c[0][0] for c in data.withColumn.call_args_list]
    assert out is data
    assert added == mod.delta_column_names(COLS, "2023-05-31")


@pytest.mark.parametrize("date,first,last", [
    ("2023-05-31", [4, 5, 6], [1, 2, 3]),
    ("2023-02-28", [1, 2, 3], [10, 11, 12]),
    ("2023-01-31", [12, 1, 2], [9, 10, 11]),
    ("2023-12-31", [11, 12, 1], [8, 9, 10]),
])
def test_cohort_rotation(monkeypatch, capsys, date, first, last):
    mod, _ = _load(monkeypatch)
    mod.create_delta_features(_mock_frame(COLS), date)
    out = capsys.readouterr().out.splitlines()
    cohort_array = eval(out[1])
    assert cohort_array[0] == first      # Q3
    assert cohort_array[3] == last       # Q0
    assert sorted(sum(cohort_array, [])) == list(range(1, 13))


def test_column_names_12_month_stems():
    from synthmart.retention_model.delta_features import delta_column_names
    names = delta_column_names(["DD_ls_dpm_balavg_" + str(i) for i in range(1, 13)], "2023-05-31")
    stem = [n for n in names if n.startswith("DD_ls_dpm_balavg_")]
    assert stem == ["DD_ls_dpm_balavg_" + s for s in ["Q3_avg", "Q2_avg", "Q1_avg", "Q0_avg", "M0_M1_diff",
                                                      "Q0_Q1_diff", "Q0_Q2_diff", "Q0_Q3_diff", "Q0_Q1_perc",
                                                      "Q0_Q2_perc", "Q0_Q3_perc"]]


def test_column_names_6_month_stems_skip_10_and_underscore_0():
    from synthmart.retention_model.delta_features import delta_column_names
    names = delta_column_names(["ods_trcnt0", "ods_trcnt5", "rev_10", "x_0", "addresschange1"], "2023-05-31")
    assert "ods_trcntC0_avg" in names and "ods_trcntC0_C1_perc" in names
    assert not any(n.startswith("rev_1C") or n.startswith("x_C") for n in names)
    # the hard-coded product / revenue blocks are always added
    assert names[-9:] == ["no_of_products_C0_avg", "no_of_products_C1_avg", "no_of_products_M0_M1_diff",
                          "no_of_products_C0_C1_diff", "no_of_products_C0_C1_perc",
                          "rev_C0_avg", "rev_C1_avg", "rev_C0_C1_diff", "rev_C0_C1_perc"]


def test_scoring_set_gets_342_columns():
    from synthmart.retention_model.delta_features import delta_column_names
    cfg = real_config_class()
    names = delta_column_names(cfg.scoring_columns, "2025-07-31")
    assert len(names) == 13 * 11 + 38 * 5 + 5 + 4
    assert len(set(names)) == len(names)


def test_model_inputs_come_from_delta_features():
    from synthmart.retention_model.delta_features import delta_column_names
    cfg = real_config_class()
    names = set(delta_column_names(cfg.scoring_columns, "2025-07-31"))
    derived = [c for c in cfg.ncols if c.endswith(("_avg", "_diff", "_perc"))]
    assert len(derived) == 12
    assert set(derived) <= names


def test_drop_avg_line_is_commented_out():
    src = open(rm_file("delta_features.py")).read()
    assert '# data = data.drop(*[c for c in data.columns if c.endswith("avg")])' in src


def test_mocked_frame_without_month_columns(monkeypatch):
    # only the hard-coded product / revenue blocks are added
    mod, _ = _load(monkeypatch)
    data = _mock_frame(["cust_key", "callcount"])
    mod.create_delta_features(data, "2023-05-31")
    added = [c[0][0] for c in data.withColumn.call_args_list]
    assert len(added) == 9
    assert added[0] == "no_of_products_C0_avg" and added[-1] == "rev_C0_C1_perc"


@pytest.mark.spark
def test_real_spark_names_and_values(spark):
    from synthmart.retention_model.delta_features import create_delta_features, delta_column_names
    row = ["1"] + [float(i) for i in range(1, len(COLS))]
    df = spark.createDataFrame([row], COLS)
    out = create_delta_features(df, "2023-05-31")
    assert out.columns == COLS + delta_column_names(COLS, "2023-05-31")
    r = out.collect()[0]
    # balavg_i = i; Q3 = months 4,5,6, Q0 = months 1,2,3
    assert r["DD_ls_dpm_balavg_Q3_avg"] == 5.0
    assert r["DD_ls_dpm_balavg_Q0_avg"] == 2.0
    assert r["DD_ls_dpm_balavg_M0_M1_diff"] == 1.0
    assert r["DD_ls_dpm_balavg_Q0_Q3_diff"] == -3.0
    assert r["DD_ls_dpm_balavg_Q0_Q3_perc"] == pytest.approx(-0.6)


@pytest.mark.spark
def test_real_spark_halves_and_zero_division(spark):
    from synthmart.retention_model.delta_features import create_delta_features
    values = {"ods_tramt" + str(i): 0.0 for i in range(3)}
    values.update({"ods_tramt" + str(i): 6.0 for i in range(3, 6)})
    row = []
    for c in COLS:
        row.append("1" if c == "cust_key" else values.get(c, 1.0))
    out = create_delta_features(spark.createDataFrame([row], COLS), "2023-05-31").collect()[0]
    assert out["ods_tramtC0_avg"] == 6.0
    assert out["ods_tramtC1_avg"] == 0.0
    assert out["ods_tramtC0_C1_diff"] == 6.0
    assert out["ods_tramtC0_C1_perc"] is None          # 6 / 0 -> null
    assert out["rev_C0_C1_diff"] == 0.0
    assert out["no_of_products_M0_M1_diff"] == 0.0
