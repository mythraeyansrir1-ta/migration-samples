def reject_fraction(record, predicates):
    failures=[]
    for label, fn in predicates:
        try:
            if not fn(record): failures.append(label)
        except Exception as exc: failures.append("%s:%s" % (label, exc))
    return failures
def quarantine(records, predicates):
    accepted, rejected=[],[]
    for rec in records:
        errors=reject_fraction(rec, predicates)
        (rejected if errors else accepted).append((rec, errors) if errors else rec)
    return accepted, rejected
