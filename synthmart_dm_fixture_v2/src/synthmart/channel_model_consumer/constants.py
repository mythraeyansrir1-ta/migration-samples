# consumer channel codes (same codes the IQ load maps to display names)
MOB = "MOB"
WEB = "WEB"
ATM = "ATM"
BR = "BR"
CALL = "CALL"
UNK = "UNK"

CHANNELS = [MOB, WEB, ATM, BR, CALL]

# label index used by the spark model, order is fixed once a model is trained
CHANNEL_TO_IDX = {MOB: 0.0, WEB: 1.0, ATM: 2.0, BR: 3.0, CALL: 4.0}
IDX_TO_CHANNEL = {int(v): k for k, v in CHANNEL_TO_IDX.items()}

# feature column per channel
SESSION_COL = {
    MOB: "mobile_sessions",
    WEB: "web_sessions",
    ATM: "atm_txn_cnt",
    BR: "branch_txn_cnt",
    CALL: "call_cnt",
}

SHARE_COL = {k: v.replace("_sessions", "").replace("_txn_cnt", "").replace("_cnt", "") + "_share"
             for k, v in SESSION_COL.items()}

# consumer segments from the stage load
CONS_SEGMENTS = ("CONS", "WLTH")

MIN_EVENTS = 2

# display order on the IQ customer card
DISPLAY_ORDER = [MOB, WEB, BR, ATM, CALL]
