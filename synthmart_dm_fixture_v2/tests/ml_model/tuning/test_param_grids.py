import pytest

from synthmart.ml_model.tuning import param_grids as pg


@pytest.mark.parametrize("grid,size", [(pg.GBT_GRID, 12), (pg.RF_GRID, 27), (pg.SK_RF_GRID, 36), (pg.LR_GRID, 6)])
def test_grid_size(grid, size):
    assert pg.grid_size(grid) == size


def test_grid_size_empty():
    assert pg.grid_size({}) == 1


def test_describe(capsys):
    pg.describe(pg.GBT_GRID, "gbt")
    out = capsys.readouterr().out
    assert out.startswith("gbt: 12 combinations")
    assert "maxDepth" in out


def test_random_space_covers_grid():
    for k in pg.GBT_RANDOM_SPACE:
        assert k in pg.GBT_GRID


def test_cv_settings():
    assert pg.CV_FOLDS >= 2
    assert pg.PRIMARY_METRIC == "areaUnderROC"
    assert 0 < pg.TUNING_SAMPLE_FRACTION <= 1


def test_total_fits_reasonable():
    # the full grid once ran for 31 hours; keep the default one small
    assert pg.grid_size(pg.GBT_GRID) * pg.CV_FOLDS <= 60


# ---------------------------------------------------------------------------
# hyperparameter_search needs sklearn + matplotlib at import time; the module-level
# importorskip used to skip the whole file (grid tests included), so it is per test now
@pytest.fixture
def hs():
    pytest.importorskip("pyspark")
    pytest.importorskip("sklearn")
    pytest.importorskip("matplotlib")
    from synthmart.ml_model.tuning import hyperparameter_search
    return hyperparameter_search


def test_estimate_runtime_scales_with_grid(hs):
    small = hs.estimate_runtime({"a": [1]}, folds=3)
    big = hs.estimate_runtime(pg.GBT_GRID, folds=3)
    assert big > small
    # 12 combos x 3 folds x 420s / 4 parallel = 1.05h
    assert big == pytest.approx(12 * 3 * 420.0 / 3600.0 / pg.PARALLELISM)


def test_best_iter(hs):
    pd = pytest.importorskip("pandas")
    curve = pd.DataFrame({"maxIter": [10, 20, 40, 60], "valid_auc": [0.70, 0.7505, 0.7508, 0.751]})
    assert hs.best_iter(curve) == 20
    assert hs.best_iter(curve, tol=0.0) == 60


def test_compare_with_current_config(hs):
    from synthmart.ml_model.config import spark_model_config
    same = dict(spark_model_config.gbt_params)
    assert hs.compare_with_current_config(same) == {}
    diff = hs.compare_with_current_config({"maxDepth": 7})
    assert diff == {"maxDepth": (spark_model_config.gbt_params["maxDepth"], 7)}
    assert hs.compare_with_current_config(None) == {}


def test_out_dir(hs):
    assert hs.OUT_DIR == "output/tuning"
