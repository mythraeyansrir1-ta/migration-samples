from synthmart.channel_model_commercial import config as cc
from synthmart.channel_model_commercial.constants import LABEL_INDEX
from synthmart.channel_model_commercial import constants as C


def test_cfg_alias():
    assert cc.cfg is cc.CommChannelConfig


def test_train_dates_match_periods():
    cfg = cc.CommChannelConfig
    assert len(cfg.train_dates) == len(cfg.train_periods)
    for d, p in zip(cfg.train_dates, cfg.train_periods):
        assert d.replace("-", "")[:6] == p


def test_train_dates_newest_first():
    assert cc.CommChannelConfig.train_dates == sorted(cc.CommChannelConfig.train_dates, reverse=True)


def test_model_path_has_run_date():
    cfg = cc.CommChannelConfig
    assert cfg.model_path == "/tables/SYNTH_MART/CHANNEL_COMM/ModelObj/model_gbt_comm2025-07-27"
    assert cfg.model_meta_path.startswith(cfg.model_path)


def test_labels_match_constants():
    assert sorted(cc.CommChannelConfig.labels) == sorted(LABEL_INDEX)


def test_feature_cols_unique():
    cols = cc.CommChannelConfig.feature_cols
    assert len(cols) == len(set(cols))
    assert cc.CommChannelConfig.key_col not in cols


def test_crm_url():
    url = cc.CrmSource.url()
    assert url.startswith("jdbc:sqlserver://sqlsrv-crm-dev.synthcorp.invalid:1433;")
    assert "databaseName=SynthCRM" in url


def test_crm_password_placeholder():
    assert cc.CrmSource.password_fallback.startswith("CHANGE_ME")


def test_sizing():
    assert cc.MEMORY > 0 and cc.VCPU > 0
    assert 0 < cc.CommChannelConfig.min_prob < 1


# ------------------------------------------------------------
# moved in from test_constants.py
def test_label_index_round_trip():
    for lbl, idx in C.LABEL_INDEX.items():
        assert C.INDEX_LABEL[idx] == lbl


def test_label_index_is_dense():
    assert sorted(C.LABEL_INDEX.values()) == list(range(len(C.LABEL_INDEX)))


def test_unknown_not_a_model_label():
    assert C.PREF_UNKNOWN not in C.LABEL_INDEX


def test_display_names_cover_labels():
    for lbl in C.LABEL_INDEX:
        assert lbl in C.DISPLAY_NAMES


def test_code_sets_disjoint():
    assert not set(C.ONLINE_CODES) & set(C.BRANCH_CODES)
    assert not set(C.WIRE_TYPES) & set(C.ACH_TYPES)


def test_min_activity():
    assert C.MIN_ACTIVITY == 3


def test_comm_segment():
    assert C.COMM_SEGMENT == "COMM"
    assert "RM" in C.RM_ROLES
