import pytest
pytest.importorskip("pyspark")
pytest.importorskip("pandas")
from synthmart.eda import profile_tables as pt
from synthmart.iq_pipelines import schema_constants as sc
pytest.importorskip("numpy")
from synthmart.eda import correlation_scan as cs


def test_tables_are_marts():
    assert sc.MART_INSIGHTS_FEED in pt.TABLES
    for t in pt.TABLES:
        assert t.startswith(sc.DATA_MART_NAME + ".")


def test_sample_fraction_small():
    assert 0 < pt.SAMPLE_FRACTION <= 0.1


def test_out_dir_relative():
    assert not pt.OUT_DIR.startswith("/")


# def test_profile_real_tables(spark):
#     # needs the marts in a metastore
#     pdf = pt.profile(spark)
#     assert len(pdf) == len(pt.TABLES)


# ------------------------------------------------------------
# moved in from test_correlation_scan.py
def test_numeric_cols_in_c360_catalog():
    from lakeio.get_schema import load_catalog
    cat = load_catalog()
    c360 = [k for k in cat if k.endswith(".FTR_CUSTOMER_360")][0]
    cols = [c.split(":")[0] for c in cat[c360]["columns"].split("|")]
    assert set(cs.NUMERIC) <= set(cols)


def test_threshold():
    assert 0.5 < cs.HIGH_CORR < 1.0


def test_plot_matrix_needs_matplotlib(in_tmp):
    pytest.importorskip("matplotlib")
    import numpy as np
    p = cs.plot_matrix(np.eye(2), ["a", "b"], path="plots/c.png")
    assert p
