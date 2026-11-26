import io

from synthmart.reporting import email_digest


def test_digest_lines_all_good():
    lines = email_digest.digest_lines("2024-03-31", {"txn_count": 1200, "amount_base_sum": 5.5,
                                                     "dpd30_share": 0.02}, [], [])
    assert lines[0] == "synthmart daily digest for 2024-03-31"
    assert "Transactions: 1,200" in lines
    assert lines[-1].startswith("All jobs completed")


def test_emit_with_failures():
    buf = io.StringIO()
    email_digest.emit("2024-03-31", {}, failed_jobs=["b", "a"], stale_tables=["t"], stream=buf)
    text = buf.getvalue()
    assert "Subject: [synthmart][ATTENTION] daily digest 2024-03-31" in text
    assert "Failed jobs (2): a, b" in text
    assert "Stale tables (1): t" in text
