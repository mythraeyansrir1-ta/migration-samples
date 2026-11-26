"""Plain-text formatting for console and e-mail reports.

The USAGE text is printed by the reporting launch scripts; it only *mentions*
spark-submit, nothing here launches anything.
"""

USAGE = """\
Reports are launched with the wrapper script, for example:

    scripts/run_reports.sh --run-date 2024-03-31

which calls spark-submit with the reporting defaults. To run one report by hand:

    spark-submit --master yarn --deploy-mode client src/synthmart/reporting/run_reports.py --run-date 2024-03-31
"""

SPARK_SUBMIT_HINT = "Tip: add '--conf spark.sql.shuffle.partitions=50' to spark-submit for small months."


def format_number(value, decimals=0):
    if value is None:
        return "-"
    return ("{:,.%df}" % decimals).format(float(value))


def format_pct(value, decimals=1):
    if value is None:
        return "-"
    return ("{:.%df}%%" % decimals).format(float(value) * 100)


def format_delta(value, decimals=1):
    if value is None:
        return "-"
    sign = "+" if value > 0 else ""
    return sign + format_pct(value, decimals)


def pad_table(headers, rows):
    """Render rows as a fixed-width text table."""
    cells = [[str(h) for h in headers]] + [["-" if c is None else str(c) for c in r] for r in rows]
    widths = [max(len(row[i]) for row in cells) for i in range(len(headers))]
    lines = []
    for idx, row in enumerate(cells):
        lines.append("  ".join(c.ljust(widths[i]) for i, c in enumerate(row)).rstrip())
        if idx == 0:
            lines.append("  ".join("-" * w for w in widths))
    return "\n".join(lines)


def truncate(text, width=60):
    text = text or ""
    return text if len(text) <= width else text[:width - 3] + "..."
