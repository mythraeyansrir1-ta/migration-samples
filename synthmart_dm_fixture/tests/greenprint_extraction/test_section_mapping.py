import pytest

from synthmart.greenprint_extraction import section_mapping as sm


def test_layout_is_valid():
    assert sm.validate_layout() == []


def test_sections_in_order():
    assert list(sm.SECTION_METRICS) == ["RELATIONSHIP", "WALLET", "RISK", "OPPORTUNITY", "SERVICE"]


def test_section_for():
    assert sm.section_for("bureau_score") == "RISK"
    assert sm.section_for("channel_cnt") == "SERVICE"
    assert sm.section_for("no_such_metric") is None


def test_metric_to_section_flat():
    m = sm.metric_to_section()
    assert len(m) == len(sm.all_metrics())
    assert m["total_bal"] == "WALLET"


def test_metric_to_section_duplicate(monkeypatch):
    dup = dict(sm.SECTION_METRICS)
    dup["SERVICE"] = list(dup["SERVICE"]) + ["total_bal"]
    monkeypatch.setattr(sm, "SECTION_METRICS", dup)
    with pytest.raises(ValueError, match="mapped twice"):
        sm.metric_to_section()
    assert any("mapped twice" in p for p in sm.validate_layout())


def test_missing_label_reported(monkeypatch):
    labels = dict(sm.METRIC_LABELS)
    labels.pop("hh_size")
    monkeypatch.setattr(sm, "METRIC_LABELS", labels)
    assert "no label for hh_size" in sm.validate_layout()


def test_mapping_rows():
    rows = sm.mapping_rows()
    assert rows[0] == ("tenure_yrs", "RELATIONSHIP", 1, "Relationship tenure (years)")
    assert len(rows) == len(sm.all_metrics())


def test_stack_expression():
    expr = sm.stack_expression(["a", "b"])
    assert expr == "stack(2, 'a', cast(a as double), 'b', cast(b as double)) as (metric_nm, metric_val)"


def test_share_and_integer_flags_disjoint():
    assert not sm.SHARE_METRICS & sm.INTEGER_METRICS


def test_layout_version():
    assert sm.LAYOUT_VERSION == "v3"


@pytest.mark.parametrize("section", list(sm.SECTION_METRICS))
def test_each_section_has_metrics(section):
    metrics = sm.SECTION_METRICS[section]
    assert 3 <= len(metrics) <= 6
    assert all(sm.section_for(m) == section for m in metrics)


def test_labels_have_no_trailing_space():
    assert all(v == v.strip() for v in sm.METRIC_LABELS.values())


def test_no_orphan_labels():
    # labels for metrics that were removed from the layout
    orphans = sorted(set(sm.METRIC_LABELS) - set(sm.all_metrics()))
    assert orphans == []


def test_stack_expression_single():
    assert sm.stack_expression(["x"]) == "stack(1, 'x', cast(x as double)) as (metric_nm, metric_val)"


def test_stack_expression_section_arg_ignored():
    assert sm.stack_expression(["a"], section="RISK") == sm.stack_expression(["a"])


def test_mapping_rows_orders_start_at_one():
    orders = {}
    for metric, section, order, _ in sm.mapping_rows():
        orders.setdefault(section, []).append(order)
    for section, o in orders.items():
        assert o == list(range(1, len(o) + 1)), section
