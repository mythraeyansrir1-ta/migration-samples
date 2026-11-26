"""Registry of published features: owning table, type and description.

Pure Python so it can be imported by notebooks, docs tooling and tests
without a Spark session.
"""

from collections import OrderedDict

from synthmart.common import table_names as tn

FEATURES = OrderedDict([
    ("txn_count_30d", (tn.FEAT_TXN_VELOCITY, "INT", "Transactions in the last 30 days")),
    ("amount_sum_30d", (tn.FEAT_TXN_VELOCITY, "DECIMAL(18,2)", "Base-currency spend in the last 30 days")),
    ("distinct_merchants_30d", (tn.FEAT_TXN_VELOCITY, "INT", "Distinct merchants in the last 30 days")),
    ("avg_utilization_30d", (tn.FEAT_BALANCE_TREND, "DOUBLE", "Mean credit utilization over 30 days")),
    ("utilization_slope_90d", (tn.FEAT_BALANCE_TREND, "DOUBLE", "Least-squares utilization slope over 90 days")),
    ("max_dpd_90d", (tn.FEAT_BALANCE_TREND, "INT", "Worst days-past-due in 90 days")),
    ("interactions_30d", (tn.FEAT_INTERACTION_SIGNALS, "INT", "Contacts in the last 30 days")),
    ("complaints_90d", (tn.FEAT_INTERACTION_SIGNALS, "INT", "Complaints in the last 90 days")),
    ("avg_sentiment_30d", (tn.FEAT_INTERACTION_SIGNALS, "DOUBLE", "Mean sentiment score over 30 days")),
    ("applications_180d", (tn.FEAT_APPLICATION_PROFILE, "INT", "Applications in the last 180 days")),
    ("declines_180d", (tn.FEAT_APPLICATION_PROFILE, "INT", "Declined applications in 180 days")),
    ("bureau_score", (tn.FEAT_CUSTOMER_RISK, "INT", "Latest synthetic bureau score")),
    ("tenure_months", (tn.FEAT_CUSTOMER_RISK, "INT", "Months since the customer first appeared")),
])

# Columns of synth_features.feat_store_wide that feed the models (order matters for the assembler).
MODEL_FEATURES = [
    "txn_count_30d", "amount_sum_30d", "avg_utilization_30d", "max_dpd_90d", "interactions_30d",
    "complaints_90d", "applications_180d", "bureau_score", "tenure_months",
]

OWNERS = {
    tn.FEAT_TXN_VELOCITY: "risk-analytics",
    tn.FEAT_BALANCE_TREND: "risk-analytics",
    tn.FEAT_INTERACTION_SIGNALS: "customer-insights",
    tn.FEAT_APPLICATION_PROFILE: "credit-decisioning",
    tn.FEAT_CUSTOMER_RISK: "risk-analytics",
}


def feature_table(name):
    return FEATURES[name][0]


def features_for_table(table):
    return [name for name, (owner, _, _) in FEATURES.items() if owner == table]


def feature_tables():
    seen = []
    for table, _, _ in FEATURES.values():
        if table not in seen:
            seen.append(table)
    return seen


def unknown_features(names):
    return [n for n in names if n not in FEATURES]
