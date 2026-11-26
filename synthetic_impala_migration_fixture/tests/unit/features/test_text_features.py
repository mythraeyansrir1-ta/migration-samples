import pytest

pytest.importorskip("pyspark")

from synthmart.features import text_features as tf  # noqa: E402


def test_tokenize():
    assert tf.tokenize("The card AND the PIN-reset") == ["card", "pin", "reset"]
    assert tf.tokenize(None) == []


def test_tokenize_tags_dedupes():
    assert tf.tokenize_tags(["card_limit", "LIMIT_increase"]) == ["card", "limit", "increase"]


def test_add_tag_tokens(spark):
    df = spark.createDataFrame([(1, ["late_fee"])], "customer_sk BIGINT, tags ARRAY<STRING>")
    assert tf.add_tag_tokens(df).first().tag_tokens == ["late", "fee"]
