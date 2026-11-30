# Tests that were started while porting the analysis notebooks into jobs.
# Most of them need the cluster (Hive metastore + the real partitions) so they are commented
# out until the integration environment exists (SM-290). The two at the bottom still run.
import os

import pytest


# def test_c360_matches_notebook_counts(spark):
#     nb_counts = {"COMM": 41203, "CONS": 812334, "WLTH": 20311}
#     df = spark.table("synth_features.ftr_customer_360").where("period = '202507'")
#     got = {r["segment_cd"]: r["count"] for r in df.groupBy("segment_cd").count().take(10)}
#     assert got == nb_counts


# def test_attrition_scores_vs_notebook(spark):
#     # notebook pulled scores to pandas and banded them by hand
#     pdf = spark.table("synth_mart.mart_attrition_scores").where("run_date = '2025-07-27'")
#     assert pdf.count() > 0


# def test_shap_top_reason_distribution():
#     import shap  # noqa
#     # TODO: compare with the notebook's summary plot numbers
#     pass


# def test_deposit_trend_flags_match_excel(spark):
#     # excel from the deposits team, 2025-06 sample of 500 customers
#     pass


# def test_nbs_rec_counts(spark):
#     # notebook: at most 3 recs per customer
#     pass


# @pytest.mark.slow
# def test_full_pipeline_dev(spark):
#     from synthmart.ml_model import run_pipeline
#     run_pipeline.main(spark, run_date="2025-07-27", stages=["features", "delta", "scoring"])


NOTEBOOK_DIR_CANDIDATES = ["Jupyter_Notebooks", "notebooks"]


def test_notebook_folder_optional(repo_root):
    # notebooks live outside src/, they are not imported by the jobs
    found = [d for d in NOTEBOOK_DIR_CANDIDATES if os.path.isdir(os.path.join(repo_root, d))]
    print("notebook folders:", found)
    assert isinstance(found, list)


def test_no_notebook_imports_in_src(repo_root):
    src = os.path.join(repo_root, "src")
    offenders = []
    for dirpath, _, files in os.walk(src):
        for f in files:
            if f.endswith(".py"):
                txt = open(os.path.join(dirpath, f)).read()
                if "import Jupyter_Notebooks" in txt or "from Jupyter_Notebooks" in txt:
                    offenders.append(f)
    assert offenders == []


@pytest.mark.skip(reason="waiting for the integration cluster (SM-290)")
def test_dev_cluster_reachable():
    assert False
