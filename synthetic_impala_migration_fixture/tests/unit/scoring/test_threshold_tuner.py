from synthmart.scoring import threshold_tuner as tt

SCORES = [0.9, 0.8, 0.4, 0.3, 0.1]
LABELS = [1, 1, 0, 1, 0]


def test_confusion():
    assert tt.confusion_at(0.5, SCORES, LABELS) == {"tp": 2, "fp": 0, "tn": 2, "fn": 1}


def test_best_threshold_by_f1():
    best = tt.best_threshold_by_f1(SCORES, LABELS)
    assert tt.f1_at(best, SCORES, LABELS) == max(tt.f1_at(t, SCORES, LABELS) for t in tt.candidate_thresholds())
    assert 0.1 < best <= 0.3


def test_flag_rate():
    assert tt.threshold_for_flag_rate(SCORES, 0.4) == 0.8
    assert tt.threshold_for_flag_rate(SCORES, 0.0) == 1.0
