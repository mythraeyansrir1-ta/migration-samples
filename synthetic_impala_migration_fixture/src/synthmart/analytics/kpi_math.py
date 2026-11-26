"""Pure-Python KPI arithmetic used by marts and reports.

Deliberately plain Python (functools.reduce, map, filter) so it can run on the
driver against small result sets and be unit-tested without Spark.
"""

from functools import reduce


def safe_divide(numerator, denominator, default=None):
    if numerator is None or not denominator:
        return default
    return float(numerator) / float(denominator)


def growth_rate(current, previous):
    """Period-over-period growth as a fraction; None when previous is 0/None."""
    if previous in (None, 0) or current is None:
        return None
    return (float(current) - float(previous)) / abs(float(previous))


def total(values):
    return reduce(lambda acc, v: acc + v, filter(lambda v: v is not None, values), 0)


def weighted_average(values, weights):
    pairs = list(filter(lambda p: p[0] is not None and p[1], zip(values, weights)))
    weight_sum = total(map(lambda p: p[1], pairs))
    if not weight_sum:
        return None
    return total(map(lambda p: p[0] * p[1], pairs)) / float(weight_sum)


def moving_average(values, window):
    if window <= 0:
        raise ValueError("window must be positive")
    out = []
    for i in range(len(values)):
        chunk = values[max(0, i - window + 1):i + 1]
        out.append(total(chunk) / float(len(chunk)))
    return out


def median(values):
    data = sorted(v for v in values if v is not None)
    if not data:
        return None
    mid = len(data) // 2
    if len(data) % 2:
        return float(data[mid])
    return (data[mid - 1] + data[mid]) / 2.0


def compound_monthly_growth(first, last, months):
    if not first or months <= 0 or last is None:
        return None
    return (float(last) / float(first)) ** (1.0 / months) - 1.0


def approval_rate(approved, submitted):
    return safe_divide(approved, submitted, default=0.0)
