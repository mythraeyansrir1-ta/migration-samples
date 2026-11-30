# channel codes as they come out of core_channel_usage_monthly
CH_BRANCH = "BR"
CH_ONLINE = "WEB"
CH_MOBILE = "MOB"
CH_RM = "RM"
CH_CALL = "CALL"

ONLINE_CODES = ("WEB", "MOB", "API")
BRANCH_CODES = ("BR", "BRANCH", "ATM")

# txn types for payments
WIRE_TYPES = ("WIRE", "WIRE_IN", "WIRE_OUT", "WIRE_FEE")
ACH_TYPES = ("ACH_DR", "ACH_CR")

# label values
PREF_BRANCH = "BRANCH"
PREF_ONLINE = "ONLINE"
PREF_RM = "RM"
PREF_PAYMENTS = "PAYMENTS"
PREF_UNKNOWN = "UNK"

LABEL_INDEX = {PREF_BRANCH: 0, PREF_ONLINE: 1, PREF_RM: 2, PREF_PAYMENTS: 3}
INDEX_LABEL = {v: k for k, v in LABEL_INDEX.items()}

# commercial segment code from the stage load
COMM_SEGMENT = "COMM"

# rm roles that count as relationship coverage
RM_ROLES = ("RM", "PRM", "TM")

# minimum activity for a customer to get a label in training
MIN_ACTIVITY = 3

# display names used by the IQ app (iq_pipelines maps these again, keep in sync)
DISPLAY_NAMES = {
    PREF_BRANCH: "Branch",
    PREF_ONLINE: "Online Banking",
    PREF_RM: "Relationship Manager",
    PREF_PAYMENTS: "Treasury / Payments",
    PREF_UNKNOWN: "Unknown",
}
