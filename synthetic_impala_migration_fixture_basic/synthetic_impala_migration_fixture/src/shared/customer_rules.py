def classify_lifecycle(active_days_90, last_seen_days, products, balance):
    if last_seen_days is None: return "UNKNOWN"
    if last_seen_days > 180: return "DORMANT"
    if active_days_90 >= 20 and products >= 2 and balance >= 5000: return "ENGAGED"
    if active_days_90 >= 5: return "ACTIVE"
    return "LOW_ACTIVITY"
