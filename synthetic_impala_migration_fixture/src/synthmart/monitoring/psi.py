"""Population Stability Index (pure Python)."""

import math

EPSILON = 1e-6
THRESHOLDS = ((0.10, "STABLE"), (0.25, "MODERATE_SHIFT"))


def bin_edges(values, bins=10):
    data = sorted(v for v in values if v is not None)
    if not data:
        return []
    if data[0] == data[-1]:
        return [data[0], data[-1]]
    step = (data[-1] - data[0]) / float(bins)
    return [data[0] + i * step for i in range(bins + 1)]


def distribution(values, edges):
    """Share of values per bin; the last bin is closed on the right."""
    if len(edges) < 2:
        return []
    counts = [0] * (len(edges) - 1)
    data = [v for v in values if v is not None]
    for v in data:
        for i in range(len(edges) - 1):
            last = i == len(edges) - 2
            if edges[i] <= v < edges[i + 1] or (last and v == edges[i + 1]):
                counts[i] += 1
                break
    n = float(len(data)) or 1.0
    return [c / n for c in counts]


def psi(expected, actual):
    if len(expected) != len(actual):
        raise ValueError("distributions must have the same number of bins")
    total = 0.0
    for e, a in zip(expected, actual):
        e, a = max(e, EPSILON), max(a, EPSILON)
        total += (a - e) * math.log(a / e)
    return total


def psi_from_samples(baseline, current, bins=10):
    edges = bin_edges(baseline, bins)
    return psi(distribution(baseline, edges), distribution(current, edges))


def psi_status(value):
    for limit, label in THRESHOLDS:
        if value < limit:
            return label
    return "SIGNIFICANT_SHIFT"
