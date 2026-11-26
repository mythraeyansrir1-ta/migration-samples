"""Map probabilities to score bands A (best) .. E (worst) using constants.SCORE_BANDS."""

from synthmart.common.constants import SCORE_BANDS

BAND_LABELS = tuple(b[0] for b in SCORE_BANDS)


def band_for(score):
    if score is None:
        return None
    for label, low, high in SCORE_BANDS:
        if low <= score < high:
            return label
    raise ValueError("score %r outside [0, 1]" % score)


def band_column(score_col="score"):
    """Spark Column with the same banding as band_for (pyspark imported lazily)."""
    from pyspark.sql import functions as F

    expr = None
    for label, low, high in SCORE_BANDS:
        cond = (F.col(score_col) >= low) & (F.col(score_col) < high)
        expr = F.when(cond, F.lit(label)) if expr is None else expr.when(cond, F.lit(label))
    return expr


def band_counts(scores):
    counts = dict((label, 0) for label in BAND_LABELS)
    for s in scores:
        b = band_for(s)
        if b is not None:
            counts[b] += 1
    return counts
