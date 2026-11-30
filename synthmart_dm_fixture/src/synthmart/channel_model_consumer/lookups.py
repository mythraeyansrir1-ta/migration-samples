# raw channel / event codes -> model channel
# the digital events feed and the txn feed use different code sets, both end up here

EVENT_CHANNEL = {
    "MOB": "MOB",
    "APP": "MOB",
    "IOS": "MOB",
    "ANDROID": "MOB",
    "WEB": "WEB",
    "OLB": "WEB",
    "BROWSER": "WEB",
    "IVR": "CALL",
    "CALL": "CALL",
    "CC": "CALL",
    "CHAT": "WEB",
}

TXN_CHANNEL = {
    "ATM": "ATM",
    "ITM": "ATM",
    "BR": "BR",
    "BRANCH": "BR",
    "TELLER": "BR",
    "MOB": "MOB",
    "RDC": "MOB",          # remote deposit capture is app only
    "WEB": "WEB",
    "POS": None,           # card swipes are not a channel choice
    "UNK": None,
}

# device types that mean the session was really on a phone even if channel says WEB
MOBILE_DEVICES = ("ios", "android", "mobile_web")

# event types that count as a session start
SESSION_EVENTS = ("login", "app_open", "web_login", "call_start")

# old ivr codes, removed in the 2024 telephony upgrade
# EVENT_CHANNEL.update({"VRU": "CALL", "TEL": "CALL"})

# channels the business considers "assisted" (staff involved)
ASSISTED_CHANNELS = ("BR", "CALL")
SELF_SERVICE_CHANNELS = ("MOB", "WEB", "ATM")
