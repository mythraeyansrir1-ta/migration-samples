# the heuristic the branch network used before the model (2023). Still the fallback for
# customers with too little activity for the model to say anything.
from synthmart.channel_model_consumer.constants import MOB, WEB, ATM, BR, CALL, UNK, MIN_EVENTS


def legacy_pref(mobile_sessions=0, web_sessions=0, atm_txn_cnt=0, branch_txn_cnt=0, call_cnt=0, age_yrs=None):
    vals = {MOB: mobile_sessions or 0, WEB: web_sessions or 0, ATM: atm_txn_cnt or 0,
            BR: branch_txn_cnt or 0, CALL: call_cnt or 0}
    total = sum(vals.values())
    if total < MIN_EVENTS:
        # nothing to go on: older customers default to branch, the rest to mobile
        if age_yrs is not None and age_yrs >= 65:
            return BR
        return UNK
    digital = vals[MOB] + vals[WEB]
    if digital >= 0.7 * total:
        return MOB if vals[MOB] >= vals[WEB] else WEB
    if vals[CALL] >= 0.4 * total:
        return CALL
    if vals[BR] >= vals[ATM]:
        return BR
    return ATM


def legacy_pref_row(row):
    # row is a dict or a pyspark Row
    get = row.get if hasattr(row, "get") else (lambda k, d=None: row[k] if k in row else d)
    return legacy_pref(
        get("mobile_sessions", 0),
        get("web_sessions", 0),
        get("atm_txn_cnt", 0),
        get("branch_txn_cnt", 0),
        get("call_cnt", 0),
        get("age_yrs", None),
    )


# old version: digital vs not digital only
# def legacy_pref(m, w, a, b, c):
#     return "WEB" if (m + w) > (a + b + c) else "BR"


def legacy_agreement(rows, preds):
    # share of model predictions the old heuristic would also have made
    same = sum(1 for r, p in zip(rows, preds) if legacy_pref_row(r) == p)
    return same / float(len(preds)) if preds else 0.0
