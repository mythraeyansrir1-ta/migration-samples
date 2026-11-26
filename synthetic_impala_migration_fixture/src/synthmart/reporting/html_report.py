"""Minimal HTML rendering for e-mailed report packs (no templating dependency)."""

try:
    from html import escape
except ImportError:  # pragma: no cover - very old interpreters
    from cgi import escape

STYLE = ("table{border-collapse:collapse;font-family:Arial,sans-serif;font-size:12px}"
         "th,td{border:1px solid #ccc;padding:4px 8px}th{background:#eee}")


def table(headers, rows, caption=None):
    out = ["<table>"]
    if caption:
        out.append("<caption>%s</caption>" % escape(caption))
    out.append("<tr>%s</tr>" % "".join("<th>%s</th>" % escape(str(h)) for h in headers))
    for row in rows:
        out.append("<tr>%s</tr>" % "".join("<td>%s</td>" % escape("" if c is None else str(c)) for c in row))
    out.append("</table>")
    return "\n".join(out)


def page(title, sections):
    """sections: list of (heading, html_fragment)."""
    body = "\n".join("<h2>%s</h2>\n%s" % (escape(h), frag) for h, frag in sections)
    return ("<!DOCTYPE html>\n<html><head><meta charset=\"utf-8\"><title>%s</title><style>%s</style></head>"
            "\n<body>\n<h1>%s</h1>\n%s\n</body></html>\n" % (escape(title), STYLE, escape(title), body))
