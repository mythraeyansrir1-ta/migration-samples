import pytest

pytest.importorskip("pyspark")

from synthmart.common.catalog_columns import column_names  # noqa: E402
from synthmart.reporting import report_builder as rb  # noqa: E402
from synthmart.reporting.report_config import REPORTS, get_report, reports_for_schedule  # noqa: E402


def test_report_columns_exist_in_sources():
    for name, cfg in REPORTS.items():
        assert set(cfg["columns"]) <= set(column_names(cfg["source"])), name
        assert all(r.endswith("@example.invalid") for r in cfg["recipients"])


def test_schedules_and_unknown_report():
    assert reports_for_schedule("monthly") == ["monthly_pack"]
    with pytest.raises(KeyError):
        get_report("nope")


def test_render_formats():
    headers, rows = ["a", "b"], [(1, None), (2, "x")]
    assert rb.render("csv", "t", headers, rows) == "a,b\n1,\n2,x\n"
    assert "<th>a</th>" in rb.render("html", "t", headers, rows)
    text = rb.render("text", "Title", headers, rows)
    assert text.startswith("Title\n\n") and "2  x" in text
    with pytest.raises(ValueError):
        rb.render("pdf", "t", headers, rows)
