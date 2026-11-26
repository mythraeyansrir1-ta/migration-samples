from synthmart.common import table_names as tn
from synthmart.common.catalog_columns import column_names
from synthmart.features import feature_registry as fr


def test_every_feature_lives_in_a_catalog_table():
    for name, (table, _, _) in fr.FEATURES.items():
        assert table in tn.ALL_TABLES
        assert name in column_names(table)


def test_model_features_match_wide_table():
    wide = column_names(tn.FEAT_STORE_WIDE)
    assert all(f in wide for f in fr.MODEL_FEATURES)


def test_features_for_table_and_unknown():
    assert "txn_count_30d" in fr.features_for_table(tn.FEAT_TXN_VELOCITY)
    assert fr.unknown_features(["bureau_score", "made_up"]) == ["made_up"]
    assert fr.feature_tables()[0] == tn.FEAT_TXN_VELOCITY
    assert set(fr.OWNERS) == set(fr.feature_tables())
