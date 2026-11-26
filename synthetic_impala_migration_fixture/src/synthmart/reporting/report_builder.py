"""Fetch small report result sets and render them as text, HTML or CSV rows."""

import csv
import io

from pyspark.sql import functions as F

from synthmart.reporting import html_report, text_formatting
from synthmart.reporting.report_config import get_report

MAX_ROWS = 5000


def to_csv(headers, rows):
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(headers)
    writer.writerows(rows)
    return buf.getvalue()


def render(fmt, title, headers, rows):
    if fmt == "html":
        return html_report.page(title, [(title, html_report.table(headers, rows))])
    if fmt == "csv":
        return to_csv(headers, rows)
    if fmt == "text":
        return title + "\n\n" + text_formatting.pad_table(headers, rows)
    raise ValueError("unsupported format %s" % fmt)


def fetch_rows(spark, report_name, where=None, limit=MAX_ROWS):
    """Collect a bounded result set for one report definition."""
    cfg = get_report(report_name)
    df = spark.table(cfg["source"]).select(*cfg["columns"])
    if where is not None:
        df = df.filter(where)
    rows = df.limit(limit).collect()
    return cfg["columns"], [tuple(r) for r in rows]


def build(spark, report_name, partition_col, partition_value):
    cfg = get_report(report_name)
    headers, rows = fetch_rows(spark, report_name, F.col(partition_col) == partition_value)
    return render(cfg["format"], "%s %s" % (report_name, partition_value), headers, rows)
