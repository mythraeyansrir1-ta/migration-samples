from synthmart.channel_model_consumer import constants as K
from synthmart.channel_model_consumer import lookups as lk
from synthmart.channel_model_consumer.constants import CHANNELS


def test_idx_round_trip():
    for ch, idx in K.CHANNEL_TO_IDX.items():
        assert K.IDX_TO_CHANNEL[int(idx)] == ch


def test_session_cols_cover_channels():
    assert set(K.SESSION_COL) == set(K.CHANNELS)


def test_share_col_names():
    assert K.SHARE_COL["MOB"] == "mobile_share"
    assert K.SHARE_COL["ATM"] == "atm_share"
    assert K.SHARE_COL["CALL"] == "call_share"


def test_display_order_is_permutation():
    assert sorted(K.DISPLAY_ORDER) == sorted(K.CHANNELS)


def test_unk_not_a_channel():
    assert K.UNK not in K.CHANNELS
    assert K.MIN_EVENTS == 2


# ------------------------------------------------------------
# moved in from test_lookups.py
def test_event_targets_are_model_channels():
    assert set(lk.EVENT_CHANNEL.values()) <= set(CHANNELS)


def test_txn_targets_are_model_channels_or_none():
    vals = {v for v in lk.TXN_CHANNEL.values() if v is not None}
    assert vals <= set(CHANNELS)


def test_codes_upper():
    for table in (lk.EVENT_CHANNEL, lk.TXN_CHANNEL):
        assert all(k == k.upper() for k in table)


def test_devices_lower():
    assert all(d == d.lower() for d in lk.MOBILE_DEVICES)


def test_assisted_and_self_service_split():
    assert set(lk.ASSISTED_CHANNELS) | set(lk.SELF_SERVICE_CHANNELS) == set(CHANNELS)
    assert not set(lk.ASSISTED_CHANNELS) & set(lk.SELF_SERVICE_CHANNELS)
