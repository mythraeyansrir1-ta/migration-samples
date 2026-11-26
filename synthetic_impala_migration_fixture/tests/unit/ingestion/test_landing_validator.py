from synthmart.common import table_names as tn
from synthmart.ingestion import landing_validator as lv

ACCOUNT_HEADER = ("account_id,customer_id,product_code,branch_code,open_date,close_date,status,"
                  "credit_limit,current_balance,currency_code")


def test_valid_header():
    assert lv.validate_header(ACCOUNT_HEADER, tn.RAW_ACCOUNTS) == []


def test_header_problems():
    problems = lv.validate_header(ACCOUNT_HEADER.replace("status", "state"), tn.RAW_ACCOUNTS)
    assert "missing column status" in problems
    assert "unexpected column state" in problems


def test_header_order():
    cols = ACCOUNT_HEADER.split(",")
    cols[0], cols[1] = cols[1], cols[0]
    assert lv.validate_header(",".join(cols), tn.RAW_ACCOUNTS) == ["columns out of order"]


def test_field_counts_and_ratio():
    lines = ["a|b|c", "a|b", "", "a|b|c|d", "x|y|z"]
    good, bad = lv.validate_field_counts(lines, 3, "|")
    assert (good, bad) == (2, [2, 4])
    assert lv.reject_ratio(good, len(bad)) == 0.5
    assert not lv.is_acceptable(good, len(bad))
    assert lv.is_acceptable(0, 0)
