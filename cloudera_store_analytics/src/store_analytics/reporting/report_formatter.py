"""
Report documents and their renderers (HTML e-mail body, CSV, XLSX workbook, JSON).

A report job builds a :class:`ReportDocument` -- a title, a few headline KPI tiles, and an
ordered list of :class:`ReportTable` sections -- and :func:`render_outputs` writes it in
every format the report is configured for.  Keeping the document format independent from
the renderer means the same daily sales report goes out as an Outlook-friendly HTML body
(inline styles only, no CSS classes: the Exchange relay strips ``<style>`` blocks), a CSV
per section for the store operations share and an XLSX workbook with one sheet per section
for Finance.

Column formats
--------------
``ReportTable.column_formats`` maps a column to one of ``money``, ``money0``, ``int``,
``pct`` (value already in percent units, see common.business_rules), ``ratio`` (0..1,
rendered as percent), ``decimal``, ``date``, ``rag`` (GREEN/AMBER/RED cell colouring) or
``text`` (default).  Values are never rounded in the CSV/JSON outputs -- only the HTML and
XLSX views are formatted.

openpyxl is optional on the edge nodes (it ships with the Anaconda parcel since CDH 6.3
upgrade RDE-1288); without it the xlsx format is skipped with a warning.
"""
import csv
import datetime
import decimal
import io
import json
import logging
import math
import os
import re
from collections import OrderedDict

LOG = logging.getLogger(__name__)

FORMATS = ("html", "csv", "xlsx", "json")
COLUMN_FORMATS = ("text", "money", "money0", "int", "pct", "ratio", "decimal", "date", "rag")

RAG_COLORS = {
    "GREEN": "#d4edda",
    "AMBER": "#fff3cd",
    "RED": "#f8d7da",
}
HEADER_BG = "#1f3a5f"
HEADER_FG = "#ffffff"
ZEBRA_BG = "#f4f6f9"
NEGATIVE_FG = "#b00020"
MAX_HTML_ROWS = 250
#: Excel sheet names: max 31 chars, no []:*?/\
_SHEET_INVALID = re.compile(r"[\[\]:*?/\\]")
_FILE_SAFE = re.compile(r"[^A-Za-z0-9_.-]+")


class ReportTable(object):
    """One section of a report: an ordered list of row dicts with column metadata."""

    def __init__(self, name, title, columns, rows, column_formats=None, column_labels=None, note=None,
                 truncated=False, total_rows=None):
        if not name:
            raise ValueError("a report table needs a name")
        self.name = name
        self.title = title or name
        self.columns = list(columns)
        self.rows = [OrderedDict((c, row.get(c)) for c in self.columns) for row in rows]
        self.column_formats = dict(column_formats or {})
        unknown = [f for f in self.column_formats.values() if f not in COLUMN_FORMATS]
        if unknown:
            raise ValueError("unknown column format(s) %s in table %s" % (sorted(set(unknown)), name))
        self.column_labels = dict(column_labels or {})
        self.note = note
        self.truncated = bool(truncated)
        self.total_rows = total_rows if total_rows is not None else len(self.rows)

    def __len__(self):
        return len(self.rows)

    def label(self, column):
        return self.column_labels.get(column) or column.replace("_", " ").capitalize()

    def fmt(self, column):
        return self.column_formats.get(column, "text")

    def as_dict(self):
        return OrderedDict([
            ("name", self.name), ("title", self.title), ("columns", self.columns),
            ("total_rows", self.total_rows), ("truncated", self.truncated),
            ("rows", [dict((k, json_value(v)) for k, v in row.items()) for row in self.rows]),
        ])


class ReportDocument(object):
    """A complete report: header, KPI tiles, sections and footnotes."""

    def __init__(self, report_name, title, run_date, subtitle=None, kpis=None, tables=None, notes=None,
                 metadata=None):
        self.report_name = report_name
        self.title = title
        self.run_date = run_date
        self.subtitle = subtitle
        # kpis: list of dicts {label, value, fmt, status (RAG), detail}
        self.kpis = list(kpis or [])
        self.tables = list(tables or [])
        self.notes = list(notes or [])
        self.metadata = OrderedDict(metadata or {})

    def add_table(self, table):
        if any(t.name == table.name for t in self.tables):
            raise ValueError("duplicate section %s in report %s" % (table.name, self.report_name))
        self.tables.append(table)
        return table

    def add_kpi(self, label, value, fmt="text", status=None, detail=None):
        self.kpis.append({"label": label, "value": value, "fmt": fmt, "status": status, "detail": detail})

    def table(self, name):
        for table in self.tables:
            if table.name == name:
                return table
        raise KeyError(name)

    @property
    def row_count(self):
        return sum(len(t) for t in self.tables)

    def as_dict(self):
        return OrderedDict([
            ("report_name", self.report_name),
            ("title", self.title),
            ("run_date", json_value(self.run_date)),
            ("subtitle", self.subtitle),
            ("kpis", [dict((k, json_value(v)) for k, v in kpi.items()) for kpi in self.kpis]),
            ("sections", [t.as_dict() for t in self.tables]),
            ("notes", self.notes),
            ("metadata", dict((k, json_value(v)) for k, v in self.metadata.items())),
        ])


# -------------------------------------------------------------------------------------------
# value formatting
# -------------------------------------------------------------------------------------------
def _is_missing(value):
    if value is None:
        return True
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return True
    return False


def _as_float(value):
    if isinstance(value, decimal.Decimal):
        return float(value)
    return float(value)


def format_value(value, fmt="text"):
    """Human readable rendering of ``value`` for HTML cells and KPI tiles."""
    if _is_missing(value):
        return "-"
    try:
        if fmt == "money":
            return "{:,.2f}".format(_as_float(value))
        if fmt == "money0":
            return "{:,.0f}".format(_as_float(value))
        if fmt == "int":
            return "{:,d}".format(int(round(_as_float(value))))
        if fmt == "pct":
            return "{:,.1f}%".format(_as_float(value))
        if fmt == "ratio":
            return "{:,.1f}%".format(_as_float(value) * 100.0)
        if fmt == "decimal":
            return "{:,.2f}".format(_as_float(value))
    except (TypeError, ValueError):
        return str(value)
    if fmt == "date" and isinstance(value, (datetime.date, datetime.datetime)):
        return value.strftime("%Y-%m-%d")
    return str(value)


def json_value(value):
    """JSON-serialisable form of Spark/pandas values (Decimal, date, numpy scalars, NaN)."""
    if _is_missing(value):
        return None
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    if hasattr(value, "item") and not isinstance(value, (list, dict, str)):
        try:
            return value.item()
        except (ValueError, AttributeError):
            pass
    if isinstance(value, dict):
        return dict((str(k), json_value(v)) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    return value


def html_escape(value):
    text = "" if value is None else str(value)
    return (text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace('"', "&quot;").replace("'", "&#39;"))


def _is_negative(value):
    try:
        return not _is_missing(value) and _as_float(value) < 0
    except (TypeError, ValueError):
        return False


# -------------------------------------------------------------------------------------------
# frames -> tables
# -------------------------------------------------------------------------------------------
def rows_from_frame(df, max_rows=None):
    """Collect a Spark DataFrame (small, already aggregated) into a list of dicts.

    ``max_rows`` caps what is pulled to the driver; returns ``(rows, truncated)``.
    """
    if max_rows:
        collected = df.limit(int(max_rows) + 1).collect()
        truncated = len(collected) > int(max_rows)
        collected = collected[:int(max_rows)]
    else:
        collected, truncated = df.collect(), False
    return [row.asDict(recursive=True) for row in collected], truncated


def table_from_frame(name, title, df, column_formats=None, max_rows=None, column_labels=None, note=None):
    rows, truncated = rows_from_frame(df, max_rows)
    if truncated:
        LOG.warning("Section %s truncated to %d rows", name, max_rows)
        note = ((note + " ") if note else "") + "Showing the first %d rows." % max_rows
    return ReportTable(name, title, df.columns, rows, column_formats=column_formats,
                       column_labels=column_labels, note=note, truncated=truncated)


def table_from_records(name, title, records, columns=None, column_formats=None, column_labels=None, note=None):
    records = list(records)
    if columns is None:
        columns = list(records[0].keys()) if records else []
    return ReportTable(name, title, columns, records, column_formats=column_formats,
                       column_labels=column_labels, note=note)


# -------------------------------------------------------------------------------------------
# HTML
# -------------------------------------------------------------------------------------------
def _kpi_tiles_html(kpis):
    if not kpis:
        return ""
    cells = []
    for kpi in kpis:
        bg = RAG_COLORS.get(str(kpi.get("status") or "").upper(), "#eef1f5")
        detail = kpi.get("detail")
        cells.append(
            '<td style="padding:10px 14px;background:%s;border:1px solid #d0d7de;vertical-align:top;'
            'min-width:120px"><div style="font-size:11px;color:#555">%s</div>'
            '<div style="font-size:20px;font-weight:bold">%s</div>%s</td>'
            % (bg, html_escape(kpi.get("label")), html_escape(format_value(kpi.get("value"), kpi.get("fmt", "text"))),
               '<div style="font-size:11px;color:#555">%s</div>' % html_escape(detail) if detail else ""))
    return ('<table cellspacing="6" style="border-collapse:separate;margin:8px 0 16px 0"><tr>%s</tr></table>'
            % "".join(cells))


def table_html(table, max_rows=MAX_HTML_ROWS):
    parts = ['<h3 style="font-family:Arial,sans-serif;color:%s;margin:18px 0 6px 0">%s</h3>'
             % (HEADER_BG, html_escape(table.title))]
    if table.note:
        parts.append('<p style="font-family:Arial,sans-serif;font-size:12px;color:#555;margin:0 0 6px 0">%s</p>'
                     % html_escape(table.note))
    if not table.rows:
        parts.append('<p style="font-family:Arial,sans-serif;font-size:12px"><i>No rows.</i></p>')
        return "".join(parts)
    head = "".join('<th style="background:%s;color:%s;padding:4px 8px;text-align:left;font-size:12px">%s</th>'
                   % (HEADER_BG, HEADER_FG, html_escape(table.label(c))) for c in table.columns)
    body = []
    for index, row in enumerate(table.rows[:max_rows]):
        zebra = ZEBRA_BG if index % 2 else "#ffffff"
        cells = []
        for column in table.columns:
            value, fmt = row.get(column), table.fmt(column)
            style = "padding:3px 8px;font-size:12px;border-bottom:1px solid #e1e4e8"
            if fmt == "rag":
                style += ";background:%s" % RAG_COLORS.get(str(value or "").upper(), zebra)
            else:
                style += ";background:%s" % zebra
            if fmt in ("money", "money0", "int", "pct", "ratio", "decimal"):
                style += ";text-align:right"
                if _is_negative(value):
                    style += ";color:%s" % NEGATIVE_FG
            cells.append('<td style="%s">%s</td>' % (style, html_escape(format_value(value, fmt))))
        body.append("<tr>%s</tr>" % "".join(cells))
    parts.append('<table style="border-collapse:collapse;font-family:Arial,sans-serif">'
                 '<thead><tr>%s</tr></thead><tbody>%s</tbody></table>' % (head, "".join(body)))
    hidden = len(table.rows) - max_rows
    if hidden > 0 or table.truncated:
        parts.append('<p style="font-family:Arial,sans-serif;font-size:11px;color:#555">%s more row(s) in the '
                     'attachments.</p>' % ("{:,d}".format(max(hidden, 0)) if hidden > 0 else "Further"))
    return "".join(parts)


def render_html(document, max_rows=MAX_HTML_ROWS):
    """Self-contained HTML (inline styles) used as the e-mail body and the .html export."""
    run_date = format_value(document.run_date, "date")
    header = ('<h2 style="font-family:Arial,sans-serif;color:%s;margin:0">%s</h2>'
              '<p style="font-family:Arial,sans-serif;font-size:12px;color:#555;margin:2px 0 8px 0">'
              'Business date %s%s</p>'
              % (HEADER_BG, html_escape(document.title), html_escape(run_date),
                 " &middot; " + html_escape(document.subtitle) if document.subtitle else ""))
    sections = "".join(table_html(t, max_rows=max_rows) for t in document.tables)
    notes = ""
    if document.notes:
        notes = ('<ul style="font-family:Arial,sans-serif;font-size:11px;color:#555">%s</ul>'
                 % "".join("<li>%s</li>" % html_escape(n) for n in document.notes))
    footer = ('<p style="font-family:Arial,sans-serif;font-size:10px;color:#888;margin-top:20px">'
              'Generated by store_analytics report %s. Questions: retail-data-eng@synthmart.example</p>'
              % html_escape(document.report_name))
    return ("<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>%s</title></head>"
            "<body style=\"margin:12px\">%s%s%s%s%s</body></html>"
            % (html_escape(document.title), header, _kpi_tiles_html(document.kpis), sections, notes, footer))


# -------------------------------------------------------------------------------------------
# CSV / JSON / XLSX
# -------------------------------------------------------------------------------------------
def _csv_cell(value):
    if _is_missing(value):
        return ""
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return "|".join(str(v) for v in value)
    if isinstance(value, dict):
        return json.dumps(json_value(value), sort_keys=True)
    return value


def table_csv_text(table, delimiter=","):
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=delimiter, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
    writer.writerow(table.columns)
    for row in table.rows:
        writer.writerow([_csv_cell(row.get(c)) for c in table.columns])
    return buffer.getvalue()


def safe_file_name(text):
    cleaned = _FILE_SAFE.sub("_", str(text)).strip("_")
    return cleaned or "report"


def sheet_name(text, used):
    base = _SHEET_INVALID.sub(" ", str(text))[:31].strip() or "Sheet"
    name, counter = base, 2
    while name.lower() in used:
        suffix = " (%d)" % counter
        name = base[:31 - len(suffix)] + suffix
        counter += 1
    used.add(name.lower())
    return name


def write_xlsx(document, path):
    """One summary sheet (KPIs) plus one sheet per section; returns the path or None."""
    try:
        import openpyxl
        from openpyxl.styles import Font, PatternFill
    except ImportError:
        LOG.warning("openpyxl not available; skipping %s", path)
        return None
    workbook = openpyxl.Workbook()
    summary = workbook.active
    summary.title = "Summary"
    summary.append([document.title])
    summary["A1"].font = Font(bold=True, size=14)
    summary.append(["Business date", format_value(document.run_date, "date")])
    if document.subtitle:
        summary.append([document.subtitle])
    summary.append([])
    for kpi in document.kpis:
        summary.append([kpi.get("label"), json_value(kpi.get("value")), kpi.get("status") or ""])
    used = {"summary"}
    header_fill = PatternFill("solid", fgColor=HEADER_BG.lstrip("#"))
    for table in document.tables:
        sheet = workbook.create_sheet(sheet_name(table.title, used))
        sheet.append([table.label(c) for c in table.columns])
        for cell in sheet[1]:
            cell.font = Font(bold=True, color=HEADER_FG.lstrip("#"))
            cell.fill = header_fill
        for row in table.rows:
            sheet.append([_csv_cell(json_value(row.get(c))) for c in table.columns])
        for index, column in enumerate(table.columns, start=1):
            fmt = table.fmt(column)
            number_format = {"money": "#,##0.00", "money0": "#,##0", "int": "#,##0", "pct": "0.0",
                             "ratio": "0.0%", "decimal": "#,##0.00"}.get(fmt)
            if number_format:
                for cells in sheet.iter_rows(min_row=2, min_col=index, max_col=index):
                    cells[0].number_format = number_format
            width = max([len(table.label(column))] + [len(str(r.get(column) or "")) for r in table.rows[:200]])
            sheet.column_dimensions[openpyxl.utils.get_column_letter(index)].width = min(max(width + 2, 8), 50)
        sheet.freeze_panes = "A2"
    workbook.save(path)
    return path


def render_outputs(document, output_dir, formats, file_prefix=None):
    """Write ``document`` in each of ``formats`` below ``output_dir``.

    Returns an ordered ``{format: [paths]}`` (csv yields one file per section).
    """
    unknown = [f for f in formats if f not in FORMATS]
    if unknown:
        raise ValueError("unsupported report format(s): %s" % ", ".join(unknown))
    if not os.path.isdir(output_dir):
        os.makedirs(output_dir)
    prefix = safe_file_name(file_prefix or "%s_%s" % (document.report_name,
                                                      format_value(document.run_date, "date").replace("-", "")))
    outputs = OrderedDict()
    for fmt in formats:
        paths = []
        if fmt == "html":
            path = os.path.join(output_dir, prefix + ".html")
            with io.open(path, "w", encoding="utf-8") as handle:
                handle.write(render_html(document))
            paths.append(path)
        elif fmt == "csv":
            for table in document.tables:
                path = os.path.join(output_dir, "%s_%s.csv" % (prefix, safe_file_name(table.name)))
                with io.open(path, "w", encoding="utf-8", newline="") as handle:
                    handle.write(table_csv_text(table))
                paths.append(path)
        elif fmt == "json":
            path = os.path.join(output_dir, prefix + ".json")
            with io.open(path, "w", encoding="utf-8") as handle:
                json.dump(document.as_dict(), handle, indent=2, sort_keys=False, default=str)
            paths.append(path)
        elif fmt == "xlsx":
            written = write_xlsx(document, os.path.join(output_dir, prefix + ".xlsx"))
            if written:
                paths.append(written)
        outputs[fmt] = paths
        LOG.info("Rendered %s as %s: %s", document.report_name, fmt, ", ".join(os.path.basename(p) for p in paths)
                 or "(nothing)")
    return outputs
