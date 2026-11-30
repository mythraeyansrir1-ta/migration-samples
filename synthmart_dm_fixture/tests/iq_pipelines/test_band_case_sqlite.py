# Runs the CASE text built by run_attrition_scores.band_case against an in-memory sqlite
# database. No Spark needed: the expression is plain ANSI SQL, so sqlite is enough to check
# that the thresholds are applied in the right order.
import sqlite3

import pytest

pytest.importorskip("pyspark")

from synthmart.iq_pipelines.run_attrition_scores import band_case, BANDS

SCORES = [
    ("C001", 0.95),
    ("C002", 0.80),
    ("C003", 0.61),
    ("C004", 0.40),
    ("C005", 0.39),
    ("C006", 0.05),
]


@pytest.fixture
def conn():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE scores (cust_id TEXT, score REAL)")
    c.executemany("INSERT INTO scores VALUES (?, ?)", SCORES)
    yield c
    c.close()


def _banded(conn, expr):
    q = "SELECT cust_id, " + expr + " AS score_band FROM scores ORDER BY cust_id"
    return dict(conn.execute(q).fetchall())


def test_band_case_in_sqlite(conn):
    got = _banded(conn, band_case())
    assert got == {
        "C001": "VERY HIGH",
        "C002": "VERY HIGH",
        "C003": "HIGH",
        "C004": "MEDIUM",
        "C005": "LOW",
        "C006": "VERY LOW",
    }


def test_band_case_other_column(conn):
    conn.execute("ALTER TABLE scores ADD COLUMN p REAL")
    conn.execute("UPDATE scores SET p = 1 - score")
    got = _banded(conn, band_case("p"))
    assert got["C006"] == "VERY HIGH"
    assert got["C001"] == "VERY LOW"


def test_every_band_reachable(conn):
    got = set(_banded(conn, band_case()).values())
    assert {b for _, b in BANDS} <= got


def test_band_counts(conn):
    rows = conn.execute("SELECT count(*) FROM scores WHERE score >= 0.6").fetchone()
    assert rows[0] == 3
