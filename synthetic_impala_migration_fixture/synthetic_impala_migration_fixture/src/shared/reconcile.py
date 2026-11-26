def compare_totals(source_count, target_count, source_amount, target_amount, tolerance=0.01):
    count_delta=int(target_count)-int(source_count)
    amount_delta=float(target_amount)-float(source_amount)
    return {"count_delta":count_delta, "amount_delta":amount_delta,
            "count_match":count_delta==0, "amount_match":abs(amount_delta)<=tolerance}
