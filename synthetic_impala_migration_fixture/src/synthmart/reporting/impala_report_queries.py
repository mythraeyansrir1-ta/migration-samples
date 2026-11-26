"""Impala SQL used by the BI extracts.

Queries use impala-shell variable substitution (``${var:run_date}``) and are
run with ``impala-shell -B -o <file>``. They rely on Impala-specific syntax:
join hints, STRAIGHT_JOIN, NDV() and COMPUTE STATS.
"""

from synthmart.common import table_names as tn
from synthmart.common.impala_utils import compute_stats_statement, impala_shell_cmd, run_impala

QUERIES = {
    "top_customers_by_balance": """
SELECT STRAIGHT_JOIN c.customer_id, c.segment, c.region, c.total_balance, c.risk_band
FROM {customer_360} c
WHERE c.total_balance > 0
ORDER BY c.total_balance DESC
LIMIT 500""",
    "daily_channel_mix": """
SELECT d.txn_date, d.channel, SUM(d.txn_count) AS txn_count,
       SUM(d.amount_base_sum) AS amount,
       SUM(d.amount_base_sum) / SUM(SUM(d.amount_base_sum)) OVER (PARTITION BY d.txn_date) AS share
FROM {daily_summary} d
WHERE d.txn_date BETWEEN '${{var:start_date}}' AND '${{var:run_date}}'
GROUP BY d.txn_date, d.channel""",
    "watchlist_by_segment": """
SELECT c.segment, w.priority, COUNT(*) AS accounts, NDV(w.customer_sk) AS customers,
       SUM(w.balance) AS balance
FROM {watchlist} w
JOIN /* +BROADCAST */ {customer_360} c ON w.customer_sk = c.customer_sk
WHERE w.snapshot_date = '${{var:run_date}}'
GROUP BY c.segment, w.priority""",
    "merchant_leaders": """
SELECT m.category_group, m.merchant_name, m.amount_base_sum, m.rank_in_category
FROM {rankings} m
WHERE m.month_key = '${{var:month_key}}' AND m.rank_in_category <= 10
ORDER BY m.category_group, m.rank_in_category""",
}

TABLES = {
    "customer_360": tn.MART_CUSTOMER_360,
    "daily_summary": tn.MART_AGG_DAILY_TXN_SUMMARY,
    "watchlist": tn.MART_COLLECTIONS_WATCHLIST,
    "rankings": tn.MART_MERCHANT_RANKINGS,
}

STATS_TABLES = [tn.MART_CUSTOMER_360, tn.MART_AGG_DAILY_TXN_SUMMARY, tn.MART_COLLECTIONS_WATCHLIST,
                tn.MART_MERCHANT_RANKINGS]


def query_text(name):
    return QUERIES[name].format(**TABLES).strip()


def stats_script():
    return ";\n".join(compute_stats_statement(t) for t in STATS_TABLES) + ";"


def extract_cmd(name, output_file, variables):
    return impala_shell_cmd(query=query_text(name), variables=variables, output_file=output_file,
                            delimiter=",")


def run_extract(name, output_file, variables, dry_run=True):
    return run_impala(extract_cmd(name, output_file, variables), dry_run=dry_run)
