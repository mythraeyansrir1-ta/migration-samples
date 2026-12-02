# Column lists vs. the Hive catalog: every SQL Server column must come from the mart table
# (after the a_user_id -> CBM rename) or be one of the few derived columns.
import pytest

pytest.importorskip("pyspark")

from lakeio.get_schema import load_catalog
from synthmart.iq_pipelines import schema_constants as sc

DERIVED = {"CBM", "insight_cnt", "top_insight_type", "top_insight_txt", "max_priority", "second_channel",
           "util_band", "trend_rank", "feature_1", "shap_1", "feature_2", "shap_2", "feature_3", "shap_3",
           "stability_flag", "explain_txt", "age_band", "tenure_band", "status_txt"}


def _cols(qualified):
    row = load_catalog()[qualified.upper()]
    cols = [c.split(":")[0] for c in row["columns"].split("|")]
    cols += [c.split(":")[0] for c in row["partition_columns"].split("|") if c]
    return cols


@pytest.mark.parametrize(
    "table,iq_cols",
    [
        (sc.MART_RM_BOOK, sc.IQ_RM_BOOK_COLS),
        (sc.MART_PORTFOLIO_SNAPSHOT, sc.IQ_PORTFOLIO_SNAPSHOT_COLS),
        (sc.MART_NBS_RECOMMENDATIONS, sc.IQ_NBS_COLS),
        (sc.MART_PRODUCT_PENETRATION, sc.IQ_PENETRATION_COLS),
        (sc.MART_REVENUE_ATTRIBUTION, sc.IQ_REVENUE_ATTR_COLS),
        (sc.MART_SCORE_HISTORY, sc.IQ_SCORE_HISTORY_COLS),
        (sc.AUD_MODEL_METRICS, sc.IQ_MODEL_METRICS_COLS),
        (sc.AUD_JOB_RUNS, sc.IQ_JOB_RUNS_COLS),
    ],
)
def test_iq_cols_come_from_mart(table, iq_cols):
    available = set(_cols(table)) | DERIVED
    extra = sorted(set(iq_cols) - available)
    assert extra == [], table


def test_cbm_never_a_user_id():
    for name, cols in vars(sc).items():
        if name.startswith("IQ_") and name.endswith("_COLS"):
            assert "a_user_id" not in cols, name


def test_no_duplicate_columns():
    for name, cols in vars(sc).items():
        if name.startswith("IQ_") and name.endswith("_COLS"):
            assert len(cols) == len(set(cols)), name
