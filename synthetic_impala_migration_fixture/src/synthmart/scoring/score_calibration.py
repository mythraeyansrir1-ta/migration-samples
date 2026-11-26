"""Score calibration helpers (pure Python).

Platt scaling is fitted on a validation extract that is small enough to live
on the driver (a few thousand rows).
"""

import math


def sigmoid(z):
    if z >= 0:
        return 1.0 / (1.0 + math.exp(-z))
    ez = math.exp(z)
    return ez / (1.0 + ez)


def logit(p, eps=1e-6):
    p = min(max(p, eps), 1 - eps)
    return math.log(p / (1 - p))


def fit_platt(scores, labels, iterations=500, learning_rate=0.1):
    """Fit p = sigmoid(a * logit(score) + b) by gradient descent; returns (a, b)."""
    a, b = 1.0, 0.0
    xs = [logit(s) for s in scores]
    n = float(len(xs))
    for _ in range(iterations):
        ga = gb = 0.0
        for x, y in zip(xs, labels):
            err = sigmoid(a * x + b) - y
            ga += err * x
            gb += err
        a -= learning_rate * ga / n
        b -= learning_rate * gb / n
    return a, b


def apply_platt(score, a, b):
    return sigmoid(a * logit(score) + b)


def brier_score(probs, labels):
    pairs = list(zip(probs, labels))
    return sum((p - y) ** 2 for p, y in pairs) / float(len(pairs))


def calibration_table(probs, labels, bins=10):
    """[(bin_index, mean_predicted, observed_rate, count)] for non-empty bins."""
    buckets = {}
    for p, y in zip(probs, labels):
        idx = min(int(p * bins), bins - 1)
        buckets.setdefault(idx, []).append((p, y))
    out = []
    for idx in sorted(buckets):
        rows = buckets[idx]
        out.append((idx, sum(r[0] for r in rows) / len(rows), sum(r[1] for r in rows) / float(len(rows)), len(rows)))
    return out
