"""Distribution statistics (approximate quantiles) for feature monitoring and binning."""

import json

DEFAULT_PROBS = (0.01, 0.25, 0.5, 0.75, 0.99)


def compute_quantiles(df, columns, probs=DEFAULT_PROBS, rel_error=0.001):
    values = df.approxQuantile(list(columns), list(probs), rel_error)
    return {c: dict(zip(probs, v)) for c, v in zip(columns, values)}


def iqr(quantiles):
    return quantiles[0.75] - quantiles[0.25]


def bin_edges(quantiles, probs=(0.25, 0.5, 0.75)):
    """Distinct ascending edges for bucketize() from a quantile dict (pure)."""
    edges = []
    for p in probs:
        v = quantiles.get(p)
        if v is not None and (not edges or v > edges[-1]):
            edges.append(v)
    return edges


def to_json(stats):
    return json.dumps({c: {str(p): v for p, v in q.items()} for c, q in stats.items()}, sort_keys=True)
