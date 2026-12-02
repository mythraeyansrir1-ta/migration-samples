import sys
from unittest.mock import MagicMock

import pytest

from ..mock_helpers import install_mocks, load_module, rm_file

_MOCKED = [
    "matplotlib",
    "matplotlib.pyplot",
]

FUNCS = ["plot_roc_curve", "plot_pr_curve", "plot_feature_importance", "plot_confusion_matrix"]


def _load(monkeypatch):
    mocks = install_mocks(monkeypatch, _MOCKED)
    plt_mock = mocks["matplotlib.pyplot"]
    mocks["matplotlib"].pyplot = plt_mock
    plt_mock.figure.return_value = MagicMock(name="figure")
    mod = load_module(rm_file("Utils", "Plot.py"))
    return mod, plt_mock


def _load_without_matplotlib(monkeypatch):
    # a None entry in sys.modules makes "import matplotlib" raise ImportError
    monkeypatch.setitem(sys.modules, "matplotlib", None)
    monkeypatch.setitem(sys.modules, "matplotlib.pyplot", None)
    return load_module(rm_file("Utils", "Plot.py"))


@pytest.mark.parametrize("name", FUNCS)
def test_function_exists(monkeypatch, name):
    mod, _ = _load(monkeypatch)
    assert hasattr(mod, name)


def test_agg_backend_selected(monkeypatch):
    mod, plt_mock = _load(monkeypatch)
    sys.modules["matplotlib"].use.assert_called_once_with("Agg")
    assert mod.plt is plt_mock


def test_roc_curve(monkeypatch):
    mod, plt_mock = _load(monkeypatch)
    fig = mod.plot_roc_curve([0, 0.5, 1], [0, 0.8, 1], 0.8123, title="ROC - rfc")
    assert fig is plt_mock.figure.return_value
    first_plot = plt_mock.plot.call_args_list[0]
    assert first_plot[1]["label"] == "AUC = 0.812"
    plt_mock.title.assert_called_once_with("ROC - rfc")
    plt_mock.show.assert_called_once_with()


def test_pr_curve_axes(monkeypatch):
    mod, plt_mock = _load(monkeypatch)
    mod.plot_pr_curve([1, 0.5], [0, 1], 0.5)
    # recall on x, precision on y
    args = plt_mock.plot.call_args[0]
    assert args[0] == [0, 1] and args[1] == [1, 0.5]
    plt_mock.legend.assert_called_once_with(loc="lower left")


def test_feature_importance_top_n_sorted(monkeypatch):
    mod, plt_mock = _load(monkeypatch)
    names = ["rev_1", "rev_6", "DD_dpm_balcur", "ods_tramt5"]
    mod.plot_feature_importance(names, [0.1, 0.4, 0.3, 0.2], top=3)
    labels, values = plt_mock.barh.call_args[0]
    # largest at the top of a horizontal bar chart -> reversed
    assert labels == ["ods_tramt5", "DD_dpm_balcur", "rev_6"]
    assert values == [0.2, 0.3, 0.4]
    plt_mock.title.assert_called_once_with("Feature importance (top 3)")


def test_confusion_matrix(monkeypatch):
    mod, plt_mock = _load(monkeypatch)
    cm = [[5, 1], [2, 7]]
    mod.plot_confusion_matrix(cm)
    plt_mock.imshow.assert_called_once_with(cm, cmap="Blues")
    plt_mock.xticks.assert_called_once_with(range(2), ("0", "1"))


def test_without_matplotlib_every_plot_is_skipped(monkeypatch, capsys):
    mod = _load_without_matplotlib(monkeypatch)
    assert mod.plt is None
    assert mod.plot_roc_curve([0, 1], [0, 1], 0.5) is None
    assert mod.plot_pr_curve([1, 0], [0, 1], 0.5, title="PR") is None
    assert mod.plot_feature_importance(["a"], [1.0]) is None
    assert mod.plot_confusion_matrix([[1, 0], [0, 1]]) is None
    out = capsys.readouterr().out
    assert "matplotlib not installed, skipping ROC curve" in out
    assert "matplotlib not installed, skipping PR" in out


def test_used_by_model_training():
    src = open(rm_file("model_training.py")).read()
    assert "from synthmart.retention_model.Utils import Plot" in src
    assert "Plot.plot_confusion_matrix(cm)" in src


def test_always_true():
    assert True
