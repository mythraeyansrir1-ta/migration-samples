def score_with_override(score, manual_override=None):
    if manual_override is not None: return float(manual_override)
    return min(100.0, max(0.0, float(score)))
