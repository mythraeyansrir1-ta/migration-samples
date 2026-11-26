from synthmart.reporting import html_report


def test_table_escapes_values():
    html = html_report.table(["col<1>"], [("a&b",), (None,)], caption="Cap")
    assert "<th>col&lt;1&gt;</th>" in html
    assert "<td>a&amp;b</td>" in html
    assert "<td></td>" in html
    assert "<caption>Cap</caption>" in html


def test_page_wraps_sections():
    page = html_report.page("Pack", [("Section", "<p>x</p>")])
    assert page.startswith("<!DOCTYPE html>")
    assert "<h1>Pack</h1>" in page and "<h2>Section</h2>" in page
