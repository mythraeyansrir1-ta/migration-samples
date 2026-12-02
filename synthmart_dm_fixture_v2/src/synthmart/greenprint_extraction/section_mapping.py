"""Greenprint (account planning blueprint) layout: which metric goes in which section.

The app layout is versioned (LAYOUT_VERSION); adding a metric here without an app
release means it is extracted but not shown.
"""
from collections import OrderedDict

LAYOUT_VERSION = "v3"

# section -> ordered metric names
SECTION_METRICS = OrderedDict([
    ("RELATIONSHIP", ["tenure_yrs", "products_held", "hh_size", "age_yrs"]),
    ("WALLET", ["total_bal", "dda_avg_bal", "sav_avg_bal", "cd_avg_bal", "deposit_share"]),
    ("RISK", ["attrition_score", "attrition_decile", "utilization_pct", "dpd_max", "bureau_score"]),
    ("OPPORTUNITY", ["nbs_top_propensity", "nbs_rec_cnt", "rev_upside", "total_rev_12m"]),
    ("SERVICE", ["digital_sessions", "branch_txn_cnt", "channel_cnt"]),
])

# human readable labels (the app shows these as tooltips)
METRIC_LABELS = {
    "tenure_yrs": "Relationship tenure (years)",
    "products_held": "Product families held",
    "hh_size": "Household size",
    "age_yrs": "Customer age",
    "total_bal": "Total balances",
    "dda_avg_bal": "Checking average balance",
    "sav_avg_bal": "Savings average balance",
    "cd_avg_bal": "CD average balance",
    "deposit_share": "Deposit share of total balances",
    "attrition_score": "Attrition risk score",
    "attrition_decile": "Attrition risk decile",
    "utilization_pct": "Card utilisation",
    "dpd_max": "Max days past due",
    "bureau_score": "Bureau score",
    "nbs_top_propensity": "Top next-best-solution propensity",
    "nbs_rec_cnt": "Open recommendations",
    "rev_upside": "Revenue upside estimate",
    "total_rev_12m": "Revenue, last 12 months",
    "digital_sessions": "Digital sessions this month",
    "branch_txn_cnt": "Branch transactions this month",
    "channel_cnt": "Channels used",
}

# metrics that are shares and must be between 0 and 1
SHARE_METRICS = {"deposit_share", "utilization_pct", "nbs_top_propensity", "attrition_score"}

# metrics we round before extracting (the app shows them as integers)
INTEGER_METRICS = {"products_held", "hh_size", "age_yrs", "attrition_decile", "dpd_max", "bureau_score",
                   "nbs_rec_cnt", "digital_sessions", "branch_txn_cnt", "channel_cnt"}

# layout v2 (retired 2025-03)
# SECTION_METRICS_V2 = {
#     "RELATIONSHIP": ["tenure_yrs", "products_held"],
#     "WALLET": ["total_bal"],
#     "RISK": ["attrition_score"],
#     "OPPORTUNITY": ["nbs_top_propensity"],
# }


def section_for(metric_nm):
    """Returns the section a metric belongs to.

    Args:
        metric_nm (str): Metric name.

    Returns:
        str: Section name, or None when the metric is not in the layout.
    """
    for section, metrics in SECTION_METRICS.items():
        if metric_nm in metrics:
            return section
    return None


def metric_to_section():
    # flat dict metric -> section
    out = {}
    for section, metrics in SECTION_METRICS.items():
        for m in metrics:
            if m in out:
                raise ValueError("metric %s mapped twice (%s, %s)" % (m, out[m], section))
            out[m] = section
    return out


def all_metrics():
    return [m for ms in SECTION_METRICS.values() for m in ms]


def mapping_rows():
    # (metric_nm, blueprint_section, metric_order, label) rows for a small spark frame
    rows = []
    for section, metrics in SECTION_METRICS.items():
        for i, m in enumerate(metrics, 1):
            rows.append((m, section, i, METRIC_LABELS.get(m, m)))
    return rows


def validate_layout():
    """Checks labels exist for every metric and no metric is mapped twice.

    Returns:
        list: Problems found (empty when the layout is fine).
    """
    problems = []
    try:
        metric_to_section()
    except ValueError as e:
        problems.append(str(e))
    for m in all_metrics():
        if m not in METRIC_LABELS:
            problems.append("no label for " + m)
    for m in SHARE_METRICS | INTEGER_METRICS:
        if section_for(m) is None:
            problems.append("flag set for unmapped metric " + m)
    return problems


def stack_expression(metric_cols, section=None):
    """Builds a stack() expression that unpivots metric columns to (metric_nm, metric_val).

    Args:
        metric_cols (list): Column names to unpivot.
        section (str): Unused, kept for the old call sites.

    Returns:
        str: e.g. "stack(2, 'a', cast(a as double), 'b', cast(b as double)) as (metric_nm, metric_val)"
    """
    pairs = ", ".join("'%s', cast(%s as double)" % (c, c) for c in metric_cols)
    return "stack(%d, %s) as (metric_nm, metric_val)" % (len(metric_cols), pairs)


if __name__ == "__main__":
    print("layout", LAYOUT_VERSION, "metrics:", len(all_metrics()))
    print(validate_layout() or "layout ok")
