"""Decision-threshold selection on a labelled validation extract (pure Python)."""


def confusion_at(threshold, scores, labels):
    tp = fp = tn = fn = 0
    for s, y in zip(scores, labels):
        pred = 1 if s >= threshold else 0
        if pred and y:
            tp += 1
        elif pred and not y:
            fp += 1
        elif not pred and y:
            fn += 1
        else:
            tn += 1
    return {"tp": tp, "fp": fp, "tn": tn, "fn": fn}


def f1_at(threshold, scores, labels):
    c = confusion_at(threshold, scores, labels)
    denom = 2 * c["tp"] + c["fp"] + c["fn"]
    return 0.0 if denom == 0 else 2.0 * c["tp"] / denom


def candidate_thresholds(steps=100):
    return [i / float(steps) for i in range(1, steps)]


def best_threshold_by_f1(scores, labels, steps=100):
    return max(candidate_thresholds(steps), key=lambda t: (f1_at(t, scores, labels), -t))


def threshold_for_flag_rate(scores, target_rate):
    """Smallest threshold that flags at most target_rate of the population."""
    ordered = sorted(scores, reverse=True)
    k = int(len(ordered) * target_rate)
    if k <= 0:
        return 1.0
    return ordered[k - 1]
