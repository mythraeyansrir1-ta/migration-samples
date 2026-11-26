import pytest

pytest.importorskip("pyspark")

from synthmart.common import udfs  # noqa: E402


@pytest.mark.parametrize("email,expected", [
    ("Customer.0002@Example.com", "c***@example.com"),
    ("a@b.example", "a***@b.example"),
    ("not-an-email", None),
    (None, None),
])
def test_mask_email(email, expected):
    assert udfs.mask_email(email) == expected


def test_normalize_phone():
    assert udfs.normalize_phone("(555) 010-0001") == "+5550100001"
    assert udfs.normalize_phone("12-34") is None
    assert udfs.normalize_phone(None) is None


@pytest.mark.parametrize("amount,label", [(5, "XS"), ("50.0", "S"), (-500, "M"), (5000, "L"), (20000, "XL"), (None, None)])
def test_amount_bucket(amount, label):
    assert udfs.amount_bucket(amount) == label


def test_stable_hash_is_deterministic_and_null_safe():
    assert udfs.stable_hash("a", 1) == udfs.stable_hash("a", "1")
    assert udfs.stable_hash(None, "x") == udfs.stable_hash("", "x")
    assert udfs.stable_hash("a", "b") != udfs.stable_hash("b", "a")
    assert len(udfs.stable_hash("x")) == 64


def test_registered_udfs_callable_from_sql(spark):
    udfs.register_udfs(spark)
    row = spark.sql("SELECT synth_mask_email('Customer0001@example.com') AS e, "
                    "synth_amount_bucket(42.0) AS b").first()
    assert row.e == "c***@example.com"
    assert row.b == "S"
