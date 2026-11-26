"""Pure-Python numeric transforms shared by feature jobs and notebooks."""

import math
from functools import reduce


def log1p(value):
    if value is None:
        return None
    return math.log1p(max(float(value), 0.0))


def safe_ratio(numerator, denominator, default=0.0):
    if numerator is None or not denominator:
        return default
    return float(numerator) / float(denominator)


def winsorize(values, lower_pct=0.01, upper_pct=0.99):
    """Clip a list of numbers to the given percentiles (nearest-rank)."""
    clean = sorted(v for v in values if v is not None)
    if not clean:
        return list(values)
    lo = clean[int(lower_pct * (len(clean) - 1))]
    hi = clean[int(upper_pct * (len(clean) - 1))]
    return [None if v is None else min(max(v, lo), hi) for v in values]


def bucketize(value, edges, labels=None):
    """Return the index (or label) of the first edge greater than value."""
    if value is None:
        return None
    for i, edge in enumerate(edges):
        if value < edge:
            return labels[i] if labels else i
    return labels[len(edges)] if labels else len(edges)


def mean(values):
    present = list(filter(lambda v: v is not None, values))
    if not present:
        return None
    return reduce(lambda a, b: a + b, present) / float(len(present))


def zscores(values):
    mu = mean(values)
    if mu is None:
        return list(values)
    sq = list(map(lambda v: (v - mu) ** 2, [v for v in values if v is not None]))
    sd = math.sqrt(reduce(lambda a, b: a + b, sq) / len(sq))
    return [None if v is None else (0.0 if sd == 0 else (v - mu) / sd) for v in values]
