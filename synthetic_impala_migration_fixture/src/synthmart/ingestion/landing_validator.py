"""Pure-Python validation of delimited landing files.

Operators sometimes copy a suspicious delivery out of HDFS onto an edge node
to look at it; this module works on plain lines of text so the same checks
run there, in unit tests, or inside an RDD ``mapPartitions``. It never opens
a filesystem connection itself.
"""

from synthmart.common.catalog_columns import column_names
from synthmart.common.schemas import DELIMITERS


def expected_columns(table):
    return column_names(table, include_partitions=False)


def validate_header(header_line, table, sep=None):
    """Return a list of human readable problems (empty when the header matches)."""
    sep = sep or DELIMITERS[table]
    observed = [h.strip().lower() for h in header_line.rstrip("\r\n").split(sep)]
    expected = expected_columns(table)
    problems = []
    for name in expected:
        if name not in observed:
            problems.append("missing column %s" % name)
    for name in observed:
        if name not in expected:
            problems.append("unexpected column %s" % name)
    if not problems and observed != expected:
        problems.append("columns out of order")
    return problems


def validate_field_counts(lines, n_fields, sep):
    """Return (good_count, [1-based line numbers with the wrong field count])."""
    good, bad = 0, []
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        if len(line.rstrip("\r\n").split(sep)) == n_fields:
            good += 1
        else:
            bad.append(number)
    return good, bad


def reject_ratio(good, bad_count):
    total = good + bad_count
    return 0.0 if total == 0 else float(bad_count) / total


def is_acceptable(good, bad_count, max_reject_ratio=0.01):
    return reject_ratio(good, bad_count) <= max_reject_ratio
