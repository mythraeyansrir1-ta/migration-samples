"""Column contract: spark_model_config vs the builders, the delta features, the schema yml and the SHAP text map."""
import csv
import os

import pytest

yaml = pytest.importorskip("yaml")
pytest.importorskip("pyspark")

from synthmart.retention_model.spark_model_config import spark_model_config as cfg
from synthmart.retention_model.delta_features import delta_column_names, ONE_BASED_STEMS
from synthmart.retention_model.preprocess import TRANS_CHANNELS, TRANS_KINDS, SNAPSHOT_FLAGS
from synthmart.retention_model.utils import monthsix, monthsix_four, txn_months

PKG = os.path.join("src", "synthmart", "retention_model")


def test_scoring_column_count():
    assert len(cfg.scoring_columns) == 128
    assert len(set(cfg.scoring_columns)) == 128


def test_delta_columns_match_function():
    assert delta_column_names(cfg.scoring_columns) == cfg.delta_columns
    assert len(cfg.delta_columns) == 85


def test_transaction_block_is_12_measures_by_6_months():
    measures = ["ods_tramt", "ods_trcnt", "card_pin_debit", "card_credit"] + \
        [ch + "_" + k for ch in TRANS_CHANNELS for k in TRANS_KINDS]
    expected = [m + str(i) for i in range(6) for m in measures]
    assert [c for c in cfg.scoring_columns if c in expected] == expected


def test_revenue_blocks():
    for stem in ("rev_", "nii_", "fee_"):
        assert [stem + str(i) for i in range(1, 7)] == [c for c in cfg.scoring_columns if c.startswith(stem)
                                                         and c[len(stem):].isdigit()]


def test_snapshot_flags_selected():
    for f in SNAPSHOT_FLAGS:
        assert f in cfg.scoring_columns


def test_model_inputs_available():
    available = set(cfg.scoring_columns) | set(cfg.delta_columns)
    assert len(cfg.ccols) == 5 and len(cfg.ncols) == 25
    assert cfg.columns == ["cust_key"] + cfg.ccols + cfg.ncols + ["label"]
    missing = [c for c in cfg.ccols + cfg.ncols if c not in available]
    assert missing == []


def test_one_based_stems_have_six_months():
    for stem in ONE_BASED_STEMS:
        assert all(stem + str(i) in cfg.scoring_columns for i in range(1, 7)), stem


def test_score_output_columns():
    out = cfg.score_output_columns
    assert len(out) == 38
    assert out[:6] == ["cust_key", "rawprediction", "probability", "prediction", "prob0", "prob1"]
    assert out[6:11] == cfg.ccols and out[11:36] == cfg.ncols
    assert out[-2:] == ["risk_flag", "business_date"]


def _tables(repo_root):
    with open(os.path.join(repo_root, PKG, "scoreschema.yml")) as fh:
        return {t["name"]: t for t in yaml.safe_load(fh)["tables"]}


def test_scoreschema_has_three_destination_tables(repo_root):
    assert set(_tables(repo_root)) == {"cust_retention_scoring", "cust_retention_score_shap", "cust_retention_score"}


@pytest.mark.parametrize("table", ["cust_retention_scoring", "cust_retention_score"])
def test_scoreschema_matches_output(repo_root, table):
    t = _tables(repo_root)[table]
    names = [f["name"] for f in t["fields"]] + [p["name"] for p in t["partitions"]]
    assert names == [c.lower() for c in cfg.score_output_columns]


def test_shap_table_fields(repo_root):
    t = _tables(repo_root)["cust_retention_score_shap"]
    assert [f["name"] for f in t["fields"]] == ["cust_key", "prediction", "probability", "risk_flag", "reason1",
                                                "reason2", "reason3", "friendly_reason"]


def test_shap_text_mapping_covers_model_inputs(repo_root):
    with open(os.path.join(repo_root, PKG, "shap_column_text_mapping.csv")) as fh:
        mapped = {r["Feature"] for r in csv.DictReader(fh)}
    assert {c + "_shap" for c in cfg.ccols + cfg.ncols} == mapped


def test_monthsix_boundaries():
    tw = list(monthsix("2025-07-31", "none").keys())
    assert len(tw) == 12
    assert tw[0] == "2025-01-01" and tw[1] == "2025-01-31"
    assert tw[10] == "2025-06-01" and tw[11] == "2025-06-30"
    assert txn_months(tw) == ["202501", "202502", "202503", "202504", "202505", "202506"]


def test_monthsix_four_labels():
    m = monthsix_four("2025-07-31", "rev_")
    keys = list(m.keys())
    assert keys[:6] == ["2025-01-31", "2025-02-28", "2025-03-31", "2025-04-30", "2025-05-31", "2025-06-30"]
    assert [m[k] for k in keys[:6]] == ["rev_" + str(i) for i in range(1, 7)]
    assert m["2025-10-31"] == "rev_10"


def test_catalog_sources_and_destinations(repo_root):
    with open(os.path.join(repo_root, "synthetic_table_catalog.csv")) as fh:
        cat = {r["qualified_name"]: r for r in csv.DictReader(fh)}
    big = sorted(q for q, r in cat.items() if "VERY LARGE" in r["description"])
    assert big == ["SYNTH_CORE.account_fact_profit", "SYNTH_FEAT.deposit_txn"]
    tables = _tables(repo_root)
    for name, t in tables.items():
        cols = [c.split(":")[0] for c in cat["SYNTH_MART." + name]["columns"].split("|")]
        assert cols == [f["name"] for f in t["fields"]], name
