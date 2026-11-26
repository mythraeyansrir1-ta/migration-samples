"""Static report definitions. Recipients are placeholder mailboxes."""

from synthmart.common import table_names as tn

REPORTS = {
    "executive_kpis": {
        "source": tn.MART_VW_EXECUTIVE_KPIS,
        "columns": ["txn_date", "txn_count", "amount_base_sum", "exposure", "dpd30_plus_count"],
        "schedule": "daily",
        "recipients": ["exec-reporting@example.invalid"],
        "format": "html",
    },
    "collections_watchlist": {
        "source": tn.MART_COLLECTIONS_WATCHLIST,
        "columns": ["snapshot_date", "account_sk", "customer_sk", "days_past_due", "balance", "risk_score",
                    "priority"],
        "schedule": "daily",
        "recipients": ["collections-team@example.invalid"],
        "format": "csv",
    },
    "reconciliation": {
        "source": tn.AUDIT_ROW_COUNT_RECONCILIATION,
        "columns": ["source_table", "target_table", "partition_value", "source_rows", "target_rows", "diff",
                    "status"],
        "schedule": "daily",
        "recipients": ["data-ops@example.invalid"],
        "format": "text",
    },
    "monthly_pack": {
        "source": tn.MART_AGG_MONTHLY_PRODUCT_PERF,
        "columns": ["month_key", "product_name", "active_accounts", "new_accounts", "total_balance",
                    "revenue_estimate"],
        "schedule": "monthly",
        "recipients": ["finance-analytics@example.invalid"],
        "format": "html",
    },
}


def get_report(name):
    if name not in REPORTS:
        raise KeyError("unknown report %s (known: %s)" % (name, ", ".join(sorted(REPORTS))))
    return REPORTS[name]


def reports_for_schedule(schedule):
    return sorted(k for k, v in REPORTS.items() if v["schedule"] == schedule)
