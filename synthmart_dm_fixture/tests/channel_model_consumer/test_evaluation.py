import pytest
np = pytest.importorskip("numpy")
pytest.importorskip("sklearn")
from synthmart.channel_model_consumer import evaluation as ev
import os
pytest.importorskip("matplotlib")
from synthmart.channel_model_consumer import plots
from synthmart.channel_model_consumer import train, score
pytest.importorskip("sklearn")  # run_monthly -> train -> sklearn
from synthmart.channel_model_consumer import run_monthly as rm


def test_to_names():
    assert ev.to_names([0, 1.0, 4, 9]) == ["MOB", "WEB", "CALL", "UNK"]


def test_top2_accuracy():
    probs = [[0.6, 0.3, 0.1], [0.1, 0.2, 0.7], [0.5, 0.4, 0.1]]
    classes = [0, 1, 2]
    assert ev.top2_accuracy([1, 0, 2], probs, classes) == pytest.approx(1 / 3.0)


def test_agreement():
    assert ev.agreement([1, 2, 3], [1, 2, 0]) == pytest.approx(2 / 3.0)
    assert ev.agreement([], []) == 0.0


def test_basic_metrics_perfect():
    m = ev.basic_metrics([0, 1, 2, 1], [0, 1, 2, 1])
    assert m["accuracy"] == 1.0


def test_save_report(tmp_path):
    p = ev.save_report({"accuracy": 0.5}, name="x.json", out_dir=str(tmp_path))
    assert p.endswith("x.json")


# ------------------------------------------------------------
# moved in from test_plots.py
def test_plot_confusion_writes_png(in_tmp):
    cm = np.array([[5, 1], [2, 7]])
    p = plots.plot_confusion(cm, labels=["MOB", "WEB"], name="cm_test.png")
    assert os.path.exists(p)


def test_plot_prob_hist(in_tmp):
    p = plots.plot_prob_hist(np.linspace(0, 1, 50), name="hist_test.png", bins=5)
    assert p.endswith("hist_test.png")


def test_plot_rf_importance(in_tmp):
    p = plots.plot_rf_importance(["a", "b", "c"], [0.5, 0.3, 0.2], name="imp_test.png", top_n=2)
    assert os.path.exists(p)


# ------------------------------------------------------------
# moved in from test_train_score.py
def test_make_assembler_uses_feature_cols():
    asm = train.make_assembler(["a", "b"])
    assert asm.getInputCols() == ["a", "b"]


def test_softmax_sums_to_one():
    out = score._softmax([1.0, 2.0, 3.0])
    assert abs(sum(out) - 1.0) < 1e-9


def test_class_weights_note():
    pd = pytest.importorskip("pandas")
    note = train.class_weights_note(pd.DataFrame({"label": [0, 0, 1]}))
    assert note is not None


# ------------------------------------------------------------
# moved in from test_run_monthly.py
def test_args_from_argv_defaults():
    rd, p, train = rm.args_from_argv([])
    assert rd[:4] + rd[5:7] == p
    assert train is True


def test_args_from_argv_positional():
    assert rm.args_from_argv(["2025-06-29", "--no-train"]) == ("2025-06-29", "202506", False)
    assert rm.args_from_argv(["2025-06-29", "202505"]) == ("2025-06-29", "202505", True)


def test_with_retry_succeeds_second_time():
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("preempted")
        return "ok"

    assert rm.with_retry(flaky, retries=1, wait=0) == "ok"
    assert len(calls) == 2


def test_with_retry_gives_up():
    def bad():
        raise RuntimeError("x")

    with pytest.raises(RuntimeError):
        rm.with_retry(bad, retries=0, wait=0)
