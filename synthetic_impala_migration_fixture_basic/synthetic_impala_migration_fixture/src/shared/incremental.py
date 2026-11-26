def should_process(source_date, watermark, grace_days=2):
    if source_date is None: return False
    return watermark is None or source_date >= watermark
def next_watermark(current, observed):
    candidates=[v for v in (current, observed) if v is not None]
    return max(candidates) if candidates else None
