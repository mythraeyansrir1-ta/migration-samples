from synthmart.reporting import text_formatting as tf


def test_numbers_and_percentages():
    assert tf.format_number(1234567.891, 2) == "1,234,567.89"
    assert tf.format_number(None) == "-"
    assert tf.format_pct(0.1234) == "12.3%"
    assert tf.format_delta(0.05) == "+5.0%"
    assert tf.format_delta(-0.05) == "-5.0%"


def test_pad_table():
    out = tf.pad_table(["name", "n"], [("alpha", 1), ("b", None)])
    assert out.splitlines() == ["name   n", "-----  -", "alpha  1", "b      -"]


def test_truncate_and_usage_text():
    assert tf.truncate("x" * 10, 5) == "xx..."
    assert tf.truncate(None) == ""
    assert "spark-submit" in tf.USAGE
