def weighted_score(features, weights, missing_penalty=0):
    score=0.0
    for name, weight in weights.items():
        value=features.get(name)
        score += missing_penalty if value is None else float(value)*float(weight)
    return max(0.0, min(100.0, score))
def risk_band(score, low=25, high=65):
    if score >= high: return "HIGH"
    if score >= low: return "MEDIUM"
    return "LOW"
